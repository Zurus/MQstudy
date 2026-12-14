package com.example.mq.inventory.events;

import com.example.mq.common.MqProperties;
import com.example.mq.common.metrics.ProducerMetrics;
import com.example.mq.common.InventoryFailedEvent;
import com.example.mq.common.InventoryReservedEvent;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

/**
 * ЗАГЛУШКА (ветка learn, P5): saga-publisher inventory-service вырезан
 * (задача 19).
 *
 * <p>Эталон (InventoryReserved/InventoryFailed в topic inventory.events,
 * key=orderId, конверт, acks=all, тег reference/v1.0):
 * <pre>
 *   git show reference/v1.0:inventory-service/src/main/java/com/example/mq/inventory/events/KafkaInventoryEventPublisher.java
 * </pre>
 *
 * <p>Скелет сохранён: реализация порта {@link InventoryEventPublisher}
 * для Kafka-режима и конструктор (KafkaTemplate, ObjectMapper,
 * MqProperties, ProducerMetrics). publish* — red с наводящим сообщением.
 */
@Component
@ConditionalOnProperty(prefix = "app.kafka", name = "enabled", havingValue = "true")
public class KafkaInventoryEventPublisher implements InventoryEventPublisher {

    private final KafkaTemplate<String, String> kafka;
    private final ObjectMapper objectMapper;
    private final MqProperties properties;
    private final ProducerMetrics producerMetrics;

    public KafkaInventoryEventPublisher(KafkaTemplate<String, String> kafka,
                                        ObjectMapper objectMapper,
                                        MqProperties properties,
                                        ProducerMetrics producerMetrics) {
        this.kafka = kafka;
        this.objectMapper = objectMapper;
        this.properties = properties;
        this.producerMetrics = producerMetrics;
    }

    @Override
    public void publishInventoryReserved(InventoryReservedEvent event) {
        throw new UnsupportedOperationException(
                "задача 19: saga — публикация InventoryReserved в Kafka "
                        + "(topic inventory.events, key=orderId, заголовок x-event-type, "
                        + "конверт EventEnvelope, acks=all)");
    }

    @Override
    public void publishInventoryFailed(InventoryFailedEvent event) {
        throw new UnsupportedOperationException(
                "задача 19: saga — публикация InventoryFailed в Kafka "
                        + "(topic inventory.events, key=orderId, заголовок x-event-type, "
                        + "конверт EventEnvelope, acks=all)");
    }
}
