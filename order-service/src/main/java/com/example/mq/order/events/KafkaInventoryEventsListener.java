package com.example.mq.order.events;

import com.example.mq.common.KafkaConstants;
import com.example.mq.common.dlq.KafkaConsumerPipeline;
import com.example.mq.order.service.OrderService;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

/**
 * ЗАГЛУШКА (ветка learn, P5): saga-consumer order-service вырезан
 * (задачи 18-20: inbox, saga happy path, компенсации).
 *
 * <p>Эталон (InventoryReserved -> CONFIRMED, InventoryFailed -> компенсация,
 * тег reference/v1.0):
 * <pre>
 *   git show reference/v1.0:order-service/src/main/java/com/example/mq/order/events/KafkaInventoryEventsListener.java
 * </pre>
 */
@Component
@ConditionalOnProperty(prefix = "app.kafka", name = "enabled", havingValue = "true")
public class KafkaInventoryEventsListener {

    private static final Logger log = LoggerFactory.getLogger(KafkaInventoryEventsListener.class);

    private final OrderService orderService;
    private final KafkaConsumerPipeline pipeline;
    private final ObjectMapper objectMapper;

    public KafkaInventoryEventsListener(OrderService orderService,
                                        @Qualifier("inventoryEventsPipeline") KafkaConsumerPipeline pipeline,
                                        ObjectMapper objectMapper) {
        this.orderService = orderService;
        this.pipeline = pipeline;
        this.objectMapper = objectMapper;
    }

    @KafkaListener(topics = KafkaConstants.INVENTORY_EVENTS_TOPIC,
            groupId = KafkaConstants.ORDERS_INVENTORY_CONSUMER_GROUP,
            containerFactory = "kafkaListenerContainerFactory")
    public void onInventoryEvents(ConsumerRecord<String, String> record, Acknowledgment ack) {
        throw new UnsupportedOperationException(
                "задача 19: @KafkaListener inventory.events (orders-inventory-group, manual ack): "
                        + "InventoryReserved -> PAID->CONFIRMED + OrderConfirmed (маркер eventId/inbox — "
                        + "задача 18); InventoryFailed -> инициирование компенсации — задача 20");
    }
}
