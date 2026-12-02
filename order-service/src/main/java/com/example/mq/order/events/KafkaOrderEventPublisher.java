package com.example.mq.order.events;

import com.example.mq.common.KafkaConstants;
import com.example.mq.common.MqProperties;
import com.example.mq.common.OrderCancelledEvent;
import com.example.mq.common.OrderCreatedEvent;
import com.example.mq.common.OrderPaidEvent;
import com.example.mq.common.errors.EventPublishException;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.util.UUID;
import java.util.concurrent.TimeUnit;

/**
 * Producer order-service (этап 5, Kafka-путь): публикует события заказа
 * в topic {@code orders.events} с ключом orderId:
 * OrderCreated, OrderPaid, OrderCancelled.
 *
 * <p>key = orderId: все события одного заказа — в одну партицию
 * (murmur2(orderId) % N), внутри партиции FIFO — порядок событий
 * одного заказа гарантирован (см. README «Этап 5»).
 *
 * <p>Публикация — только после подтверждения брокера (acks=all,
 * send().get(timeout)) — аналог publisher confirms из RabbitMQ (этап 3).
 *
 * <p><b>Учебное замечание (почему так недостаточно для продакшена):</b>
 * событие публикуется из HTTP-запроса ПОСЛЕ commit транзакции заказа —
 * между commit и публикацией окно, в котором крах процесса = заказ
 * сохранён, а событие потеряно. Надёжный вариант — transactional
 * outbox (этап 6).
 */
@Component
@ConditionalOnProperty(prefix = "app.kafka", name = "enabled", havingValue = "true")
public class KafkaOrderEventPublisher implements OrderEventPublisher {

    private static final Logger log = LoggerFactory.getLogger(KafkaOrderEventPublisher.class);

    private final KafkaTemplate<String, String> kafka;
    private final ObjectMapper objectMapper;
    private final MqProperties properties;

    public KafkaOrderEventPublisher(KafkaTemplate<String, String> kafka,
                                    ObjectMapper objectMapper,
                                    MqProperties properties) {
        this.kafka = kafka;
        this.objectMapper = objectMapper;
        this.properties = properties;
    }

    @Override
    public void publishOrderCreated(OrderCreatedEvent event) {
        publish(event.orderId(), event.eventId(), "OrderCreated", event);
    }

    @Override
    public void publishOrderPaid(OrderPaidEvent event) {
        publish(event.orderId(), event.eventId(), "OrderPaid", event);
    }

    @Override
    public void publishOrderCancelled(OrderCancelledEvent event) {
        publish(event.orderId(), event.eventId(), "OrderCancelled", event);
    }

    private void publish(UUID orderId, UUID eventId, String name, Object event) {
        String key = orderId.toString();
        String json;
        try {
            json = objectMapper.writeValueAsString(event);
        } catch (JsonProcessingException e) {
            throw new EventPublishException("Cannot serialize " + name + " to JSON: "
                    + e.getMessage(), e);
        }
        log.info("Publishing {} to Kafka {}: key={}, eventId={}", name,
                KafkaConstants.ORDERS_EVENTS_TOPIC, key, eventId);
        try {
            kafka.send(KafkaConstants.ORDERS_EVENTS_TOPIC, key, json)
                    .get(properties.getConfirmTimeout().toMillis(), TimeUnit.MILLISECONDS);
        } catch (Exception e) {
            throw new EventPublishException("Kafka did not confirm " + name
                    + " publish to " + KafkaConstants.ORDERS_EVENTS_TOPIC
                    + ": " + e.getMessage(), e);
        }
    }
}
