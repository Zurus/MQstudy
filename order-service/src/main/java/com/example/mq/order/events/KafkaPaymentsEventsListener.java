package com.example.mq.order.events;

import com.example.mq.common.KafkaConstants;
import com.example.mq.common.MqProperties;
import com.example.mq.common.PaymentCompletedEvent;
import com.example.mq.common.PaymentRefundedEvent;
import com.example.mq.common.errors.EventPublishException;
import com.example.mq.common.errors.NonRetryableException;
import com.example.mq.common.errors.TransientException;
import com.example.mq.order.service.OrderService;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.dao.DataAccessException;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.TimeUnit;

/**
 * Consumer order-service (этап 5, расширен в этапе 8 — saga): слушает
 * topic {@code payments.events} (consumer group {@code orders-group}).
 *
 * <p>«Полиглотный» топик: в нём живут события РАЗНЫХ типов
 * (PaymentCompleted, с этапа 8 — PaymentRefunded). Тип определяется
 * заголовком {@code x-event-type} (его ставят producers, этап 8):
 * <ul>
 *   <li>{@code PaymentCompleted} — CREATED -> PAID (этап 4);</li>
 *   <li>{@code PaymentRefunded} — CANCELLING -> CANCELLED: завершение
 *       компенсации (этап 8).</li>
 * </ul>
 * Неизвестный тип — log + ack (не ломаем consumer'а: в топике может
 * появиться событие другого сервиса).
 *
 * <p>Manual offset: ack только после успешной обработки (маркер eventId +
 * смена статуса + публикация — в одной транзакции, см. OrderService).
 * Таблица ошибок: transient -> in-memory retry (backoff, bounded — НЕ
 * бесконечно), non-retryable/poison/неожиданное -> DLT
 * {@code payments.events.dlt} (конечная точка: сообщения туда не
 * возвращаются).
 *
 * <p>Порядок: события одного orderId — в одной партиции (key=orderId),
 * читаются в порядке записи: PaymentRefunded не может «опережать»
 * PaymentCompleted того же заказа.
 */
@Component
@ConditionalOnProperty(prefix = "app.kafka", name = "enabled", havingValue = "true")
public class KafkaPaymentsEventsListener {

    private static final Logger log = LoggerFactory.getLogger(KafkaPaymentsEventsListener.class);

    private final OrderService orderService;
    private final KafkaTemplate<String, String> kafka;
    private final ObjectMapper objectMapper;
    private final MqProperties properties;

    public KafkaPaymentsEventsListener(OrderService orderService,
                                       KafkaTemplate<String, String> kafka,
                                       ObjectMapper objectMapper,
                                       MqProperties properties) {
        this.orderService = orderService;
        this.kafka = kafka;
        this.objectMapper = objectMapper;
        this.properties = properties;
    }

    @KafkaListener(topics = KafkaConstants.PAYMENTS_EVENTS_TOPIC,
            groupId = KafkaConstants.ORDERS_CONSUMER_GROUP,
            containerFactory = "kafkaListenerContainerFactory")
    public void onPaymentsEvents(ConsumerRecord<String, String> record, Acknowledgment ack) {
        String type = header(record, KafkaConstants.EVENT_TYPE_HEADER);
        switch (type) {
            case KafkaConstants.EVENT_PAYMENT_COMPLETED -> process(record, ack,
                    "PaymentCompleted",
                    json -> objectMapper.readValue(json, PaymentCompletedEvent.class),
                    event -> {
                        orderService.handlePaymentCompleted(event);
                        log.info("Order marked PAID (offset committed): orderId={}, paymentId={}, "
                                        + "correlationId={}",
                                event.orderId(), event.paymentId(), event.correlationId());
                    });
            case KafkaConstants.EVENT_PAYMENT_REFUNDED -> process(record, ack,
                    "PaymentRefunded",
                    json -> objectMapper.readValue(json, PaymentRefundedEvent.class),
                    event -> {
                        orderService.handlePaymentRefunded(event);
                        log.info("PaymentRefunded handled (offset committed): orderId={}, "
                                        + "paymentId={}, correlationId={}",
                                event.orderId(), event.paymentId(), event.correlationId());
                    });
            default -> {
                log.warn("Event of unknown type '{}' in {} (key={}, offset={}) is not for "
                                + "order-service — skipping (ack).",
                        type, record.topic(), record.key(), record.offset());
                ack.acknowledge();
            }
        }
    }

    /**
     * Обработка одного события: parse -> (bounded) retry -> ack / DLT.
     *
     * <p>Bounded retry: максимум {@code app.mq.retry.max-retries} попыток
     * с backoff; дальше — DLT. Ни один путь не зацикливается на сообщении
     * (см. README «Этап 8», «Почему нет бесконечного retry»).
     */
    private <E> void process(ConsumerRecord<String, String> record, Acknowledgment ack,
                             String name, Parser<E> parser,
                             java.util.function.Consumer<E> handler) {
        E event;
        try {
            event = parser.parse(record.value());
        } catch (Exception e) {
            // Poison (или чужой формат) — повторять бесполезно: в DLT.
            log.error("POISON/unreadable record in {} (key={}, offset={}): {}. "
                            + "Sending to DLT {}. Body preview: {}",
                    record.topic(), record.key(), record.offset(), e.toString(),
                    KafkaConstants.PAYMENTS_EVENTS_DLT, preview(record.value()));
            if (publishToDlt(record, "poison: " + e.getMessage())) {
                ack.acknowledge();
            }
            return;
        }

        log.info("Received {} from Kafka (key={}, offset={}): {}",
                name, record.key(), record.offset(), shortDesc(event));

        int maxRetries = properties.getRetry().getMaxRetries();
        for (int attempt = 0; ; attempt++) {
            try {
                handler.accept(event);
                ack.acknowledge();
                return;
            } catch (TransientException | DataAccessException | EventPublishException e) {
                if (attempt < maxRetries) {
                    long delayMs = properties.getRetry().backoffMillis(attempt);
                    log.warn("Transient error ({}), in-memory retry {}/{} in {}ms: {}",
                            e.getMessage(), attempt + 1, maxRetries, delayMs, shortDesc(event));
                    sleep(delayMs);
                    continue;
                }
                log.error("Retries exhausted ({} retries, last: {}): sending {} to DLT {}. {}",
                        maxRetries, e.getMessage(), name,
                        KafkaConstants.PAYMENTS_EVENTS_DLT, shortDesc(event));
                if (publishToDlt(record, "transient-retries-exhausted: " + e.getMessage())) {
                    ack.acknowledge();
                }
                return;
            } catch (NonRetryableException e) {
                log.error("Non-retryable error ({}): sending {} to DLT {}. {}",
                        e.getMessage(), name, KafkaConstants.PAYMENTS_EVENTS_DLT,
                        shortDesc(event));
                if (publishToDlt(record, "non-retryable: " + e.getMessage())) {
                    ack.acknowledge();
                }
                return;
            } catch (Exception e) {
                log.error("UNEXPECTED error while handling {} ({}): sending to DLT {}",
                        name, shortDesc(event), KafkaConstants.PAYMENTS_EVENTS_DLT, e);
                if (publishToDlt(record, "unexpected: " + e.getMessage())) {
                    ack.acknowledge();
                }
                return;
            }
        }
    }

    /** Запись в DLT (тот же key и value + заголовки причины). */
    private boolean publishToDlt(ConsumerRecord<String, String> record, String reason) {
        try {
            ProducerRecord<String, String> dl = new ProducerRecord<>(
                    KafkaConstants.PAYMENTS_EVENTS_DLT, record.key(), record.value());
            dl.headers().add(KafkaConstants.DL_SOURCE_TOPIC_HEADER,
                    record.topic().getBytes(StandardCharsets.UTF_8));
            dl.headers().add(KafkaConstants.DL_REASON_HEADER,
                    reason.getBytes(StandardCharsets.UTF_8));
            kafka.send(dl).get(properties.getConfirmTimeout().toMillis(), TimeUnit.MILLISECONDS);
            return true;
        } catch (Exception e) {
            log.error("Failed to publish to DLT {} (key={}, reason={}): {}. "
                            + "Original record will be redelivered (no ack)",
                    KafkaConstants.PAYMENTS_EVENTS_DLT, record.key(), reason, e.getMessage());
            return false;
        }
    }

    private static String header(ConsumerRecord<String, String> record, String name) {
        org.apache.kafka.common.header.Header h = record.headers().lastHeader(name);
        return h == null ? "" : new String(h.value(), StandardCharsets.UTF_8);
    }

    /** Парсер JSON: checked-исключение (JsonProcessingException) — в DLT как poison. */
    @FunctionalInterface
    private interface Parser<E> {
        E parse(String json) throws Exception;
    }

    private static String shortDesc(Object event) {
        if (event instanceof PaymentCompletedEvent e) {
            return "orderId=" + e.orderId() + ", paymentId=" + e.paymentId();
        }
        if (event instanceof PaymentRefundedEvent e) {
            return "orderId=" + e.orderId() + ", paymentId=" + e.paymentId();
        }
        return String.valueOf(event);
    }

    private static void sleep(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static String preview(String value) {
        return value.length() > 200 ? value.substring(0, 200) + "..." : value;
    }
}
