package com.example.mq.order.events;

import com.example.mq.common.EventEnvelopeCodec;
import com.example.mq.common.KafkaConstants;
import com.example.mq.common.OrderCancelledEvent;
import com.example.mq.common.OrderConfirmedEvent;
import com.example.mq.common.OrderCreatedEvent;
import com.example.mq.common.OrderFailedEvent;
import com.example.mq.common.OrderPaidEvent;
import com.example.mq.common.errors.EventPublishException;
import com.example.mq.common.metrics.ProducerMetrics;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.kafka.support.SendResult;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.util.UUID;
import java.util.concurrent.ExecutionException;

/**
 * Этап 5 (Kafka), переписан в этапе 7 под порт
 * {@link com.example.mq.order.outbox.OrderEventSender}: ЕДИНСТВЕННЫЙ, кто
 * ходит от order-service в Kafka (вызывается только OutboxRelay).
 *
 * <p>Расширен в этапе 8 (saga):
 * <ul>
 *   <li>каждое сообщение получает заголовок {@code x-event-type} — тип
 *       события; consumer'ы читают «полиглотный» топик orders.events
 *       (OrderCreated + OrderCancelled + OrderPaid + OrderFailed) и
 *       dispatch'ат по заголовку;</li>
 *   <li>новый тип — {@link OrderFailedEvent} (saga упала до оплаты).</li>
 * </ul>
 *
 * <p>Расширен в этапе 8D (версионирование событий): тело сообщения —
 * не голый JSON, а {@linkplain EventEnvelopeCodec конверт}
 * {@code {eventId, eventType, eventVersion, occurredAt, correlationId,
 * payload}} — consumer'ы видят версию схемы и могут отклонить
 * несовместимую (DLQ, UNSUPPORTED_EVENT_VERSION). Новый тип события —
 * {@link OrderConfirmedEvent} (OrderConfirmed, v1).
 *
 * <p>Расширен в этапе 9 (наблюдаемость): заголовок {@code x-correlation-id}
 * (сквозной id сценария, дублирует поле конверта — consumer читает
 * заголовок первым) и метрика mq.producer.messages.sent (растёт только
 * после подтверждения брокера).
 *
 * <p>Гарантия: блокирующий {@code .get()} — возврат = подтверждение
 * брокера (acks=all, delivery.timeout.ms=10s, retries=5 внутри него);
 * без подтверждения — {@link EventPublishException}, relay повторит
 * запись outbox с backoff.
 */
@Component
@ConditionalOnProperty(prefix = "app.kafka", name = "enabled", havingValue = "true")
public class KafkaOrderEventPublisher implements com.example.mq.order.outbox.OrderEventSender {

    private static final Logger log = LoggerFactory.getLogger(KafkaOrderEventPublisher.class);

    private final KafkaTemplate<String, String> kafka;
    private final ObjectMapper objectMapper;
    private final EventEnvelopeCodec codec;
    /** Этап 9: метрика «отправлено и подтверждено» (mq.producer.messages.sent). */
    private final ProducerMetrics producerMetrics;

    public KafkaOrderEventPublisher(KafkaTemplate<String, String> kafka,
                                    ObjectMapper objectMapper,
                                    ProducerMetrics producerMetrics) {
        this.kafka = kafka;
        this.objectMapper = objectMapper;
                // Этап 12: producer-side контракт — payload валидируется JSON
        // Schema СВОЕЙ версии до публикации (несовместимое -> отклонено)
        this.codec = new EventEnvelopeCodec(objectMapper,
                com.example.mq.common.contract.EventSchemaRegistry.defaultRegistry());
        this.producerMetrics = producerMetrics;
    }

    @Override
    public void send(OrderCreatedEvent event) {
        publish(KafkaConstants.EVENT_ORDER_CREATED, event.orderId(), event);
    }

    @Override
    public void send(OrderPaidEvent event) {
        publish(KafkaConstants.EVENT_ORDER_PAID, event.orderId(), event);
    }

    @Override
    public void send(OrderCancelledEvent event) {
        publish(KafkaConstants.EVENT_ORDER_CANCELLED, event.orderId(), event);
    }

    @Override
    public void send(OrderFailedEvent event) {
        publish(KafkaConstants.EVENT_ORDER_FAILED, event.orderId(), event);
    }

    /** Этап 8D: новый тип события (OrderConfirmed, v1). */
    @Override
    public void send(OrderConfirmedEvent event) {
        publish(KafkaConstants.EVENT_ORDER_CONFIRMED, event.orderId(), event);
    }

    /**
     * Этап 13: собрать Kafka-запись для события (конверт + заголовки),
     * не отправляя. Используется transactional-путём relay (все записи
     * группы — в одной Kafka-транзакции) и {@link #publish}.
     */
    @Override
    public org.apache.kafka.clients.producer.ProducerRecord<String, String> toRecord(Object event) {
        String type;
        UUID orderId;
        if (event instanceof OrderCreatedEvent e) {
            type = KafkaConstants.EVENT_ORDER_CREATED;
            orderId = e.orderId();
        } else if (event instanceof OrderPaidEvent e) {
            type = KafkaConstants.EVENT_ORDER_PAID;
            orderId = e.orderId();
        } else if (event instanceof OrderCancelledEvent e) {
            type = KafkaConstants.EVENT_ORDER_CANCELLED;
            orderId = e.orderId();
        } else if (event instanceof OrderFailedEvent e) {
            type = KafkaConstants.EVENT_ORDER_FAILED;
            orderId = e.orderId();
        } else if (event instanceof OrderConfirmedEvent e) {
            type = KafkaConstants.EVENT_ORDER_CONFIRMED;
            orderId = e.orderId();
        } else {
            throw new EventPublishException("Unsupported event type: " + event.getClass().getName());
        }
        try {
            // Этап 8D: тело — конверт (eventId/eventType/eventVersion/
            // occurredAt/correlationId/payload), а не голое событие
            String payload = codec.encode(type, event);
            org.apache.kafka.clients.producer.ProducerRecord<String, String> record =
                    new org.apache.kafka.clients.producer.ProducerRecord<>(
                            KafkaConstants.ORDERS_EVENTS_TOPIC, orderId.toString(), payload);
            record.headers().add(KafkaConstants.EVENT_TYPE_HEADER,
                    type.getBytes(StandardCharsets.UTF_8));
            // Этап 9: сквозной id сценария в заголовке (fallback — поле конверта)
            if (event instanceof EventEnvelopeCodec.HasEventMeta meta
                    && meta.correlationId() != null && !meta.correlationId().isBlank()) {
                record.headers().add(KafkaConstants.CORRELATION_ID_HEADER,
                        meta.correlationId().getBytes(StandardCharsets.UTF_8));
            }
            return record;
        } catch (JsonProcessingException e) {
            throw new EventPublishException("Cannot serialize " + type + " for orderId=" + orderId
                    + ": " + e.getMessage(), e);
        }
    }

    /**
     * Опубликовать событие, дождавшись подтверждения брокера
     * (acks=all, delivery timeout внутри него).
     *
     * <p>Метод блокирующий: вызывается из relay (фоновая scheduled-задача),
     * не из бизнес-транзакции и не из REST-тредов.
     *
     * @throws EventPublishException брокер не подтвердил (таймаут/ошибка)
     *         — relay обработает: retry с backoff / FAILED.
     */
    private void publish(String type, UUID orderId, Object event) {
        try {
            // .get() ждёт полный delivery producer'а (с retry внутри
            // delivery timeout): возврат = подтверждение брокера (acks=all)
            org.apache.kafka.clients.producer.ProducerRecord<String, String> record =
                    toRecord(event);
            SendResult<String, String> result = kafka.send(record).get();
            // Этап 9: «отправлено» растёт ТОЛЬКО после подтверждения брокера
            producerMetrics.recordSent(KafkaConstants.ORDERS_EVENTS_TOPIC);
            log.info("{} published to {} for orderId={} (broker ack, offset={})",
                    type, KafkaConstants.ORDERS_EVENTS_TOPIC, orderId,
                    result.getRecordMetadata().offset());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new EventPublishException("Interrupted while publishing " + type
                    + " for orderId=" + orderId, e);
        } catch (ExecutionException e) {
            // TimeoutException (delivery timeout) или broker error
            throw new EventPublishException(type + " not acknowledged by broker for orderId="
                    + orderId + ": " + e.getMessage(), e);
        }
    }
}
