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
 * ЗАГЛУШКА (ветка learn, P4/P5): consumer order-service для topic
 * {@code payments.events} вырезан.
 *
 * <p>Эталон (dispatch по x-event-type, pipeline, manual ack;
 * тег reference/v1.0):
 * <pre>
 *   git show reference/v1.0:order-service/src/main/java/com/example/mq/order/events/KafkaPaymentsEventsListener.java
 * </pre>
 */
@Component
@ConditionalOnProperty(prefix = "app.kafka", name = "enabled", havingValue = "true")
public class KafkaPaymentsEventsListener {

    private static final Logger log = LoggerFactory.getLogger(KafkaPaymentsEventsListener.class);

    private final OrderService orderService;
    private final KafkaConsumerPipeline pipeline;
    private final ObjectMapper objectMapper;

    public KafkaPaymentsEventsListener(OrderService orderService,
                                       @Qualifier("paymentsEventsPipeline") KafkaConsumerPipeline pipeline,
                                       ObjectMapper objectMapper) {
        this.orderService = orderService;
        this.pipeline = pipeline;
        this.objectMapper = objectMapper;
    }

    @KafkaListener(topics = KafkaConstants.PAYMENTS_EVENTS_TOPIC,
            groupId = KafkaConstants.ORDERS_CONSUMER_GROUP,
            containerFactory = "kafkaListenerContainerFactory")
    public void onPaymentsEvents(ConsumerRecord<String, String> record, Acknowledgment ack) {
        throw new UnsupportedOperationException(
                "задача 10: @KafkaListener payments.events (orders-group, manual ack): "
                        + "PaymentCompleted -> CREATED->PAID + OrderPaid (OrderService); "
                        + "PaymentRefunded — завершение компенсации, задача 20");
    }
}
