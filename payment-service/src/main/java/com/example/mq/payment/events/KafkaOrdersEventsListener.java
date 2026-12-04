package com.example.mq.payment.events;

import com.example.mq.common.KafkaConstants;
import com.example.mq.common.MqProperties;
import com.example.mq.common.OrderCancelledEvent;
import com.example.mq.common.OrderCreatedEvent;
import com.example.mq.common.PaymentCompletedEvent;
import com.example.mq.common.PaymentRefundedEvent;
import com.example.mq.common.errors.EventPublishException;
import com.example.mq.common.errors.NonRetryableException;
import com.example.mq.common.errors.TransientException;
import com.example.mq.payment.domain.Payment;
import com.example.mq.payment.service.PaymentService;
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
import java.util.function.Consumer;

/**
 * Consumer payment-service (этап 5, расширен в этапе 8 — saga): слушает
 * topic {@code orders.events} (consumer group {@code payments-group}).
 *
 * <p>«Полиглотный» топик: в нём живут события РАЗНЫХ типов (этап 8:
 * заголовок {@code x-event-type} ставит order-service, и listener
 * dispatch'ит по нему):
 * <ul>
 *   <li>{@code OrderCreated} — создать платёж, ходить в шлюз, опубликовать
 *       PaymentCompleted (этап 5);</li>
 *   <li>{@code OrderCancelled} — КОМПЕНСИРУЮЩЕЕ действие (этап 8):
 *       платёж COMPLETED -> REFUNDED + опубликовать PaymentRefunded.
 *       (OrderCancelled до оплаты — «платежа нет»: no-op, без возврата.)</li>
 * </ul>
 * Неизвестный тип (OrderPaid/OrderFailed — события order-service, которые
 * payment-service не интересует) — log + ack.
 *
 * <p>Manual offset: ack ТОЛЬКО после успешной обработки (платёж/возврат в
 * БД + событие опубликовано И подтверждено Kafka). Если consumer упадёт
 * ДО ack — redelivery (at-least-once), идемпотентность по eventId гасит
 * дубли (этап 6: ни второго платежа, ни второго возврата).
 *
 * <p>Обработка ошибок (bounded retry, НЕ бесконечный):
 * <ul>
 *   <li>успех → {@code acknowledge()};</li>
 *   <li>{@link TransientException} (шлюз временно недоступен),
 *       {@link DataAccessException} (БД) или {@link EventPublishException}
 *       (PaymentCompleted/PaymentRefunded не подтверждён Kafka) → повтор
 *       в памяти с backoff (app.mq.retry);</li>
 *   <li>retry исчерпаны (максимум app.mq.retry.max-retries) → DLT
 *       {@code orders.events.dlt}, ack; DLT — конечная точка:</li>
 *   <li>{@link NonRetryableException} (шлюз отклонил) или poison → сразу
 *       DLT, ack.</li>
 * </ul>
 */
@Component
@ConditionalOnProperty(prefix = "app.kafka", name = "enabled", havingValue = "true")
public class KafkaOrdersEventsListener {

    private static final Logger log = LoggerFactory.getLogger(KafkaOrdersEventsListener.class);

    private final PaymentService paymentService;
    private final KafkaPaymentEventPublisher kafkaPaymentEvents;
    private final KafkaTemplate<String, String> kafka;
    private final ObjectMapper objectMapper;
    private final MqProperties properties;

    public KafkaOrdersEventsListener(PaymentService paymentService,
                                     KafkaPaymentEventPublisher kafkaPaymentEvents,
                                     KafkaTemplate<String, String> kafka,
                                     ObjectMapper objectMapper,
                                     MqProperties properties) {
        this.paymentService = paymentService;
        this.kafkaPaymentEvents = kafkaPaymentEvents;
        this.kafka = kafka;
        this.objectMapper = objectMapper;
        this.properties = properties;
    }

    /**
     * Consumer group: по умолчанию {@code payments-group}; в интеграционном
     * тесте конкурентности (этап 8B) второй инстанц payment-service запускается
     * с другим group id — две параллельные поставки одной и той же записи
     * (at-least-once в двух инстансах).
     */
    public static final String GROUP_ID_PLACEHOLDER =
            "${app.kafka.payments-consumer-group:" + KafkaConstants.PAYMENTS_CONSUMER_GROUP + "}";

    @KafkaListener(topics = KafkaConstants.ORDERS_EVENTS_TOPIC,
            groupId = GROUP_ID_PLACEHOLDER,
            containerFactory = "kafkaListenerContainerFactory")
    public void onOrdersEvents(ConsumerRecord<String, String> record, Acknowledgment ack) {
        String type = header(record, KafkaConstants.EVENT_TYPE_HEADER);
        switch (type) {
            case KafkaConstants.EVENT_ORDER_CREATED -> process(record, ack,
                    "OrderCreated",
                    json -> objectMapper.readValue(json, OrderCreatedEvent.class),
                    event -> {
                        Payment completed = paymentService.processOrderCreated(event);
                        if (completed != null) {
                            // этап 8: товар и количество переносим в
                            // PaymentCompleted (inventory-service по ним
                            // зарезервирует товар)
                            kafkaPaymentEvents.publishPaymentCompleted(
                                    PaymentCompletedEvent.forPayment(
                                            completed.getId(), completed.getOrderId(),
                                            completed.getAmount(),
                                            event.productId(), event.quantity(),
                                            event.correlationId()));
                        }
                        log.info("Processed OrderCreated (offset committed): eventId={}, "
                                + "orderId={}, correlationId={}",
                                event.eventId(), event.orderId(), event.correlationId());
                    });
            case KafkaConstants.EVENT_ORDER_CANCELLED -> process(record, ack,
                    "OrderCancelled",
                    json -> objectMapper.readValue(json, OrderCancelledEvent.class),
                    event -> {
                        Payment refunded = paymentService.handleOrderCancelled(event);
                        if (refunded != null) {
                            kafkaPaymentEvents.publishPaymentRefunded(
                                    PaymentRefundedEvent.forRefund(
                                            refunded.getId(), refunded.getOrderId(),
                                            refunded.getAmount(), event.correlationId()));
                        }
                        log.info("Processed OrderCancelled (offset committed): eventId={}, "
                                        + "orderId={}, refund={} correlationId={}",
                                event.eventId(), event.orderId(),
                                refunded != null ? "published" : "not needed",
                                event.correlationId());
                    });
            default -> {
                // OrderPaid/OrderFailed — события order-service,
                // payment-service не нужен
                log.warn("Event of type '{}' in {} (key={}, offset={}) is not for "
                                + "payment-service — skipping (ack).",
                        type, record.topic(), record.key(), record.offset());
                ack.acknowledge();
            }
        }
    }

    /**
     * Обработка одного события: parse -> (bounded) retry -> ack / DLT.
     * Bounded: максимум app.mq.retry.max-retries попыток; дальше DLT
     * (см. README «Этап 8», «Почему нет бесконечного retry»).
     */
    private <E> void process(ConsumerRecord<String, String> record, Acknowledgment ack,
                             String name, Parser<E> parser, Consumer<E> handler) {
        E event;
        try {
            event = parser.parse(record.value());
        } catch (Exception e) {
            // Poison: тело не соответствует контракту — повторять бесполезно
            log.error("POISON record in {} (key={}, offset={}): cannot parse JSON: {}. "
                            + "Sending to DLT {} (value preview: {})",
                    record.topic(), record.key(), record.offset(),
                    e.toString(), KafkaConstants.ORDERS_EVENTS_DLT, preview(record.value()));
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
                log.error("Retries exhausted ({} retries, last error: {}): sending {} "
                                + "to DLT {}. {}",
                        maxRetries, e.getMessage(), name,
                        KafkaConstants.ORDERS_EVENTS_DLT, shortDesc(event));
                if (publishToDlt(record, "transient-retries-exhausted: " + e.getMessage())) {
                    ack.acknowledge();
                }
                return;
            } catch (NonRetryableException e) {
                log.error("Non-retryable error while processing {} ({}): {}. Sending to DLT {} "
                                + "immediately",
                        name, shortDesc(event), e.getMessage(),
                        KafkaConstants.ORDERS_EVENTS_DLT);
                if (publishToDlt(record, "non-retryable: " + e.getMessage())) {
                    ack.acknowledge();
                }
                return;
            } catch (Exception e) {
                // Неожиданная ошибка (NPE, баг и т.п.) — сразу DLT
                log.error("UNEXPECTED error while processing {} ({}): treating as "
                                + "non-retryable, sending to DLT {}",
                        name, shortDesc(event), KafkaConstants.ORDERS_EVENTS_DLT, e);
                if (publishToDlt(record, "unexpected: " + e.getMessage())) {
                    ack.acknowledge();
                }
                return;
            }
        }
    }

    /**
     * Запись в dead-letter topic: тот же key (orderId) и value (исходный JSON),
     * плюс заголовки с источником и причиной. СИНХРОННО: ждём подтверждения
     * брокера (acks=all).
     *
     * @return true, если DLT-запись подтверждена (можно ack оригинала);
     *         false — оригинал НЕ ack'им, брокер доставит его ещё раз
     */
    private boolean publishToDlt(ConsumerRecord<String, String> record, String reason) {
        try {
            ProducerRecord<String, String> dl = new ProducerRecord<>(
                    KafkaConstants.ORDERS_EVENTS_DLT, record.key(), record.value());
            dl.headers().add(KafkaConstants.DL_SOURCE_TOPIC_HEADER,
                    record.topic().getBytes(StandardCharsets.UTF_8));
            dl.headers().add(KafkaConstants.DL_REASON_HEADER,
                    reason.getBytes(StandardCharsets.UTF_8));
            kafka.send(dl).get(properties.getConfirmTimeout().toMillis(), TimeUnit.MILLISECONDS);
            return true;
        } catch (Exception e) {
            log.error("Failed to publish to DLT {} (key={}, reason={}): {}. "
                            + "Original record will be redelivered (no ack)",
                    KafkaConstants.ORDERS_EVENTS_DLT, record.key(), reason, e.getMessage());
            return false;
        }
    }

    private static String header(ConsumerRecord<String, String> record, String name) {
        org.apache.kafka.common.header.Header h = record.headers().lastHeader(name);
        return h == null ? "" : new String(h.value(), StandardCharsets.UTF_8);
    }

    private static String shortDesc(Object event) {
        if (event instanceof OrderCreatedEvent e) {
            return "eventId=" + e.eventId() + ", orderId=" + e.orderId()
                    + ", product=" + e.productId() + ", qty=" + e.quantity();
        }
        if (event instanceof OrderCancelledEvent e) {
            return "eventId=" + e.eventId() + ", orderId=" + e.orderId();
        }
        return String.valueOf(event);
    }

    /** Парсер JSON: checked-исключение (JsonProcessingException) — в DLT как poison. */
    @FunctionalInterface
    private interface Parser<E> {
        E parse(String json) throws Exception;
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
