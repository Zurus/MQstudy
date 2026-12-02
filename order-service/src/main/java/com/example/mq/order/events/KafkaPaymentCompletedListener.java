package com.example.mq.order.events;

import com.example.mq.common.KafkaConstants;
import com.example.mq.common.MqProperties;
import com.example.mq.common.OrderCancelledEvent;
import com.example.mq.common.OrderPaidEvent;
import com.example.mq.common.PaymentCompletedEvent;
import com.example.mq.common.errors.EventPublishException;
import com.example.mq.common.errors.NonRetryableException;
import com.example.mq.common.errors.TransientException;
import com.example.mq.order.service.OrderService;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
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
 * Consumer order-service (этап 5, Kafka-путь): слушает PaymentCompleted
 * из topic {@code payments.events} (consumer group {@code orders-group}).
 *
 * <p>Один topic {@code payments.events} может содержать несколько типов
 * событий — полиглотовая очередь, тип различается заголовком
 * {@code __TypeId__} (ставит Jackson2JsonMessageConverter в RabbitMQ-пути)
 * или полем eventId/структурой. Здесь мы читаем JSON и по наличию полей
 * разбираем только PaymentCompleted — другие типы событий (если появятся
 * в payments.events) пропускаются с логом (не ломают consumer'а).
 *
 * <p>Manual offset: ack только после успешного markPaid. Таблица ошибок —
 * как в KafkaOrderCreatedListener (payment-service): transient -> retry
 * в памяти (backoff), non-retryable/poison/неожиданное -> DLT
 * {@code payments.events.dlt}.
 *
 * <p>Порядок: события одного orderId всегда в одной партиции и читаются
 * в порядке записи — markPaid не может «опережать» OrderCreated того же
 * заказа (они в одной партиции orders.events/payments.events).
 */
@Component
@ConditionalOnProperty(prefix = "app.kafka", name = "enabled", havingValue = "true")
public class KafkaPaymentCompletedListener {

    private static final Logger log = LoggerFactory.getLogger(KafkaPaymentCompletedListener.class);

    private final OrderService orderService;
    private final KafkaTemplate<String, String> kafka;
    private final ObjectMapper objectMapper;
    private final MqProperties properties;

    public KafkaPaymentCompletedListener(OrderService orderService,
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
    public void onPaymentCompleted(ConsumerRecord<String, String> record, Acknowledgment ack) {
        PaymentCompletedEvent event;
        try {
            event = objectMapper.readValue(record.value(), PaymentCompletedEvent.class);
        } catch (Exception e) {
            // Poison (или другой тип сообщения, который не читается как
            // PaymentCompleted) — в DLT: повторять бесполезно.
            log.error("POISON/unreadable record in {} (key={}, offset={}): {}. "
                            + "Sending to DLT {}. Body preview: {}",
                    KafkaConstants.PAYMENTS_EVENTS_TOPIC, record.key(), record.offset(),
                    e.toString(), KafkaConstants.PAYMENTS_EVENTS_DLT, preview(record.value()));
            if (publishToDlt(record, "poison: " + e.getMessage())) {
                ack.acknowledge();
            }
            return;
        }

        log.info("Received PaymentCompleted from Kafka (key={}, offset={}): eventId={}, "
                        + "orderId={}, paymentId={}, correlationId={}",
                record.key(), record.offset(), event.eventId(), event.orderId(),
                event.paymentId(), event.correlationId());

        int maxRetries = properties.getRetry().getMaxRetries();
        for (int attempt = 0; ; attempt++) {
            try {
                orderService.handlePaymentCompleted(event);
                log.info("Order marked PAID (offset committed): orderId={}, paymentId={}, "
                                + "correlationId={}",
                        event.orderId(), event.paymentId(), event.correlationId());
                ack.acknowledge();
                return;
            } catch (TransientException | DataAccessException | EventPublishException e) {
                if (attempt < maxRetries) {
                    long delayMs = properties.getRetry().backoffMillis(attempt);
                    log.warn("Transient error ({}), in-memory retry {}/{} in {}ms: orderId={}",
                            e.getMessage(), attempt + 1, maxRetries, delayMs, event.orderId());
                    sleep(delayMs);
                    continue;
                }
                log.error("Retries exhausted ({} retries, last: {}): sending PaymentCompleted "
                                + "to DLT {}. orderId={}, paymentId={}",
                        maxRetries, e.getMessage(), KafkaConstants.PAYMENTS_EVENTS_DLT,
                        event.orderId(), event.paymentId());
                if (publishToDlt(record, "transient-retries-exhausted: " + e.getMessage())) {
                    ack.acknowledge();
                }
                return;
            } catch (NonRetryableException e) {
                // заказ не в статусе CREATED (уже PAID/CANCELLED/FAILED) —
                // повторять бессмысленно: в DLT для разбора
                log.error("Non-retryable error ({}): sending PaymentCompleted to DLT {}. "
                                + "orderId={}, paymentId={}",
                        e.getMessage(), KafkaConstants.PAYMENTS_EVENTS_DLT,
                        event.orderId(), event.paymentId());
                if (publishToDlt(record, "non-retryable: " + e.getMessage())) {
                    ack.acknowledge();
                }
                return;
            } catch (Exception e) {
                log.error("UNEXPECTED error while marking order PAID (orderId={}, paymentId={}): "
                                + "sending to DLT {}",
                        event.orderId(), event.paymentId(), KafkaConstants.PAYMENTS_EVENTS_DLT, e);
                if (publishToDlt(record, "unexpected: " + e.getMessage())) {
                    ack.acknowledge();
                }
                return;
            }
        }
    }

    /** Запись в DLT (тот же key и value + заголовки причины); см. payment-service. */
    private boolean publishToDlt(ConsumerRecord<String, String> record, String reason) {
        try {
            org.apache.kafka.clients.producer.ProducerRecord<String, String> dl =
                    new org.apache.kafka.clients.producer.ProducerRecord<>(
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
