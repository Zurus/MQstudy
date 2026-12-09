package com.example.mq.payment.events;

import com.example.mq.common.EventEnvelopeCodec;
import com.example.mq.common.KafkaConstants;
import com.example.mq.common.MqProperties;
import com.example.mq.common.PaymentCompletedEvent;
import com.example.mq.common.PaymentRefundedEvent;
import com.example.mq.common.errors.EventPublishException;
import com.example.mq.common.metrics.ProducerMetrics;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.TimeUnit;

/**
 * Producer payment-service (этап 5, расширен в этапе 8): публикует события
 * платежа в topic {@code payments.events} с ключом orderId.
 *
 * <p>Этап 8: каждое сообщение получает заголовок {@code x-event-type}
 * (PaymentCompleted / PaymentRefunded) — consumer'ы (order-service,
 * inventory-service) читают «полиглотный» топик и dispatch'ят по заголовку.
 *
 * <p>Ключ = orderId — все события одного заказа попадают в ОДНУ партицию
 * (murmur2(key) % N), и внутри партиции сохраняются FIFO: порядок событий
 * одного заказа гарантирован (см. README «Этап 5», раздел «key и порядок»).
 *
 * <p>Публикация считается успешной только после ответа брокера
 * ({@code acks=all}, {@code send().get(timeout)} — аналог publisher
 * confirms из RabbitMQ, этапа 3). Без ответа бросается
 * {@link EventPublishException} — и событие OrderCreated/OrderCancelled
 * НЕ получит ack (listener переправит его в retry/DLT). Защита от
 * сценария «операция выполнена, а событие о ней потеряно» — та же, что
 * в этапе 3.
 *
 * <p>Этап 9 (наблюдаемость): заголовок {@code x-correlation-id} (сквозной id
 * сценария; consumer читает его до разбора JSON) и метрика
 * mq.producer.messages.sent (растёт только после подтверждения брокера).
 */
@Component
@ConditionalOnProperty(prefix = "app.kafka", name = "enabled", havingValue = "true")
public class KafkaPaymentEventPublisher {

    private static final Logger log = LoggerFactory.getLogger(KafkaPaymentEventPublisher.class);

    private final KafkaTemplate<String, String> kafka;
    private final ObjectMapper objectMapper;
    private final MqProperties properties;
    /** Этап 8D: тело сообщения — конверт (eventId/eventType/eventVersion/…/payload). */
    private final EventEnvelopeCodec codec;
    /** Этап 9: метрика «отправлено и подтверждено» (mq.producer.messages.sent). */
    private final ProducerMetrics producerMetrics;

    public KafkaPaymentEventPublisher(KafkaTemplate<String, String> kafka,
                                      ObjectMapper objectMapper,
                                      MqProperties properties,
                                      ProducerMetrics producerMetrics) {
        this.kafka = kafka;
        this.objectMapper = objectMapper;
        this.properties = properties;
                // Этап 12: producer-side контракт — payload валидируется JSON
        // Schema СВОЕЙ версии до публикации (несовместимое -> отклонено)
        this.codec = new EventEnvelopeCodec(objectMapper,
                com.example.mq.common.contract.EventSchemaRegistry.defaultRegistry());
        this.producerMetrics = producerMetrics;
    }

    public void publishPaymentCompleted(PaymentCompletedEvent event) {
        publish(KafkaConstants.EVENT_PAYMENT_COMPLETED, event);
    }

    /** Этап 8: завершение компенсации — order-service переведёт заказ в CANCELLED. */
    public void publishPaymentRefunded(PaymentRefundedEvent event) {
        publish(KafkaConstants.EVENT_PAYMENT_REFUNDED, event);
    }

    private void publish(String type, Object event) {
        String key;
        String json;
        try {
            // Этап 8D: тело — конверт EventEnvelope, не голое событие
            json = codec.encode(type, event);
        } catch (JsonProcessingException e) {
            // Непредвиденная ситуация: record сериализуется всегда.
            throw new EventPublishException("Cannot serialize " + type + " to JSON: "
                    + e.getMessage(), e);
        }
        if (event instanceof PaymentCompletedEvent e) {
            key = e.orderId().toString();
        } else {
            key = ((PaymentRefundedEvent) event).orderId().toString();
        }
        log.info("Publishing {} to Kafka {}: key={}, correlationId={}",
                type, KafkaConstants.PAYMENTS_EVENTS_TOPIC, key,
                (event instanceof PaymentCompletedEvent e) ? e.correlationId()
                        : ((PaymentRefundedEvent) event).correlationId());
        try {
            org.apache.kafka.clients.producer.ProducerRecord<String, String> record =
                    new org.apache.kafka.clients.producer.ProducerRecord<>(
                            KafkaConstants.PAYMENTS_EVENTS_TOPIC, key, json);
            record.headers().add(KafkaConstants.EVENT_TYPE_HEADER,
                    type.getBytes(StandardCharsets.UTF_8));
            // Этап 9: сквозной id сценария в заголовке (fallback — поле конверта)
            if (event instanceof EventEnvelopeCodec.HasEventMeta meta
                    && meta.correlationId() != null && !meta.correlationId().isBlank()) {
                record.headers().add(KafkaConstants.CORRELATION_ID_HEADER,
                        meta.correlationId().getBytes(StandardCharsets.UTF_8));
            }
            kafka.send(record).get(properties.getConfirmTimeout().toMillis(),
                    TimeUnit.MILLISECONDS);
            // Этап 9: «отправлено» растёт ТОЛЬКО после подтверждения брокера
            producerMetrics.recordSent(KafkaConstants.PAYMENTS_EVENTS_TOPIC);
        } catch (Exception e) {
            // аналог «нет publisher confirm» из RabbitMQ: событие НЕ доставлено
            throw new EventPublishException("Kafka did not confirm " + type + " publish to "
                    + KafkaConstants.PAYMENTS_EVENTS_TOPIC + ": " + e.getMessage(), e);
        }
    }
}
