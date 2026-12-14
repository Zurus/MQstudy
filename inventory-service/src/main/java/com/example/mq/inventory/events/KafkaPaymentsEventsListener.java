package com.example.mq.inventory.events;

import com.example.mq.common.KafkaConstants;
import com.example.mq.common.dlq.KafkaConsumerPipeline;
import com.example.mq.inventory.service.InventoryService;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

/**
 * ЗАГЛУШКА (ветка learn, P5): saga-consumer inventory-service вырезан
 * (задача 19).
 *
 * <p>Эталон (PaymentCompleted -> резерв товара + InventoryReserved/Failed,
 * тег reference/v1.0):
 * <pre>
 *   git show reference/v1.0:inventory-service/src/main/java/com/example/mq/inventory/events/KafkaPaymentsEventsListener.java
 * </pre>
 */
@Component
@ConditionalOnProperty(prefix = "app.kafka", name = "enabled", havingValue = "true")
public class KafkaPaymentsEventsListener {

    private static final Logger log = LoggerFactory.getLogger(KafkaPaymentsEventsListener.class);

    private final InventoryService inventoryService;
    private final KafkaConsumerPipeline pipeline;
    private final ObjectMapper objectMapper;

    public KafkaPaymentsEventsListener(InventoryService inventoryService,
                                       KafkaConsumerPipeline pipeline,
                                       ObjectMapper objectMapper) {
        this.inventoryService = inventoryService;
        this.pipeline = pipeline;
        this.objectMapper = objectMapper;
    }

    @KafkaListener(topics = KafkaConstants.PAYMENTS_EVENTS_TOPIC,
            groupId = KafkaConstants.INVENTORY_CONSUMER_GROUP,
            containerFactory = "kafkaListenerContainerFactory")
    public void onPaymentsEvents(ConsumerRecord<String, String> record, Acknowledgment ack) {
        throw new UnsupportedOperationException(
                "задача 19: @KafkaListener payments.events (inventory-group, manual ack): "
                        + "PaymentCompleted -> резерв товара (productId/quantity, InventoryService) "
                        + "+ публикация InventoryReserved/InventoryFailed; PaymentRefunded — не наш, skip");
    }
}
