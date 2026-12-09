package com.example.mq.inventory.events;

import com.example.mq.common.EventEnvelopeCodec;
import com.example.mq.common.InventoryFailedEvent;
import com.example.mq.common.InventoryReservedEvent;
import com.example.mq.common.KafkaConstants;
import com.example.mq.common.MqProperties;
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
 * Этап 8 (saga): producer inventory-service для Kafka.
 *
 * <p>Публикует {@code InventoryReserved} / {@code InventoryFailed} в topic
 * {@code inventory.events}:
 * <ul>
 *   <li>key = {@code orderId} — события одного заказа в одну партицию;</li>
 *   <li>заголовок {@code x-event-type} — тип события (consumer'ы
 *       dispatch'ят по нему);</li>
 *   <li>{@code acks=all} + {@code send().get(timeout)}: без подтверждения
 *       брокера — {@link EventPublishException}, и транзакция резерва
 *       откатится (состояние + событие не расходятся, см.
 *       {@link com.example.mq.inventory.service.InventoryService}).</li>
 * </ul>
 *
 * <p>Потребитель — order-service (consumer group
 * {@code orders-inventory-group}): InventoryReserved -> CONFIRMED,
 * InventoryFailed -> компенсация.
 *
 * <p>Этап 9 (наблюдаемость): заголовок {@code x-correlation-id} (сквозной id
 * сценария) и метрика mq.producer.messages.sent (растёт только после
 * подтверждения брокера).
 */
@Component
@ConditionalOnProperty(prefix = "app.kafka", name = "enabled", havingValue = "true")
public class KafkaInventoryEventPublisher implements InventoryEventPublisher {

    private static final Logger log = LoggerFactory.getLogger(KafkaInventoryEventPublisher.class);

    private final KafkaTemplate<String, String> kafka;
    private final ObjectMapper objectMapper;
    private final MqProperties properties;
    /** Этап 8D: тело сообщения — конверт (eventId/eventType/eventVersion/…/payload). */
    private final EventEnvelopeCodec codec;
    /** Этап 9: метрика «отправлено и подтверждено» (mq.producer.messages.sent). */
    private final ProducerMetrics producerMetrics;

    public KafkaInventoryEventPublisher(KafkaTemplate<String, String> kafka,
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

    @Override
    public void publishInventoryReserved(InventoryReservedEvent event) {
        publish(KafkaConstants.EVENT_INVENTORY_RESERVED, event.orderId(), event);
    }

    @Override
    public void publishInventoryFailed(InventoryFailedEvent event) {
        publish(KafkaConstants.EVENT_INVENTORY_FAILED, event.orderId(), event);
    }

    private void publish(String type, java.util.UUID orderId, Object event) {
        String json;
        try {
            // Этап 8D: тело — конверт EventEnvelope, не голое событие
            json = codec.encode(type, event);
        } catch (JsonProcessingException e) {
            throw new EventPublishException("Cannot serialize " + type + " to JSON: "
                    + e.getMessage(), e);
        }
        String key = orderId.toString();
        log.info("Publishing {} to Kafka {}: key={}, correlationId={}",
                type, KafkaConstants.INVENTORY_EVENTS_TOPIC, key,
                (event instanceof InventoryReservedEvent e) ? e.correlationId()
                        : ((InventoryFailedEvent) event).correlationId());
        try {
            org.apache.kafka.clients.producer.ProducerRecord<String, String> record =
                    new org.apache.kafka.clients.producer.ProducerRecord<>(
                            KafkaConstants.INVENTORY_EVENTS_TOPIC, key, json);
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
            producerMetrics.recordSent(KafkaConstants.INVENTORY_EVENTS_TOPIC);
        } catch (Exception e) {
            // аналог «нет publisher confirm»: событие НЕ доставлено —
            // транзакция резерва откатится, listener повторит доставку
            throw new EventPublishException("Kafka did not confirm " + type + " publish to "
                    + KafkaConstants.INVENTORY_EVENTS_TOPIC + ": " + e.getMessage(), e);
        }
    }
}
