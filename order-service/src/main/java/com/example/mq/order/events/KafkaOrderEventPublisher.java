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
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;

import java.util.UUID;
import java.util.concurrent.ExecutionException;

/**
 * Публикатор событий заказа в Kafka (Kafka-режим, этап 5) —
 * с этапа 7 реализует порт {@link com.example.mq.order.outbox.OrderEventSender}
 * и его ЕДИНСТВЕННЫЙ вызывающий — {@link com.example.mq.order.outbox.OutboxRelay}.
 *
 * <p>Ключевое отличие от этапа 5: класс больше НЕ публикует события из
 * бизнес-транзакции. Бизнес-код (OrderService) пишет события в outbox
 * (таблица, та же транзакция), а relay ходит сюда — вне бизнес-транзакций.
 * Dual write устранён (см. README «Этап 7»).
 *
 * <ul>
 *   <li>Топик {@value KafkaConstants#ORDERS_EVENTS_TOPIC}, key = orderId:
 *       события одного заказа — в одну партицию, порядок сохранён (этап 5);</li>
 *   <li>acks=all (этап 3): {@link #publish} блокирует до подтверждения
 *       записи брокером (producer delivery timeout, retries внутри него);
 *       без подтверждения — {@link EventPublishException}, relay повторит
 *       запись outbox с backoff.</li>
 * </ul>
 */
@Component
@ConditionalOnProperty(prefix = "app.kafka", name = "enabled", havingValue = "true")
public class KafkaOrderEventPublisher implements com.example.mq.order.outbox.OrderEventSender {

    private static final Logger log = LoggerFactory.getLogger(KafkaOrderEventPublisher.class);

    private final KafkaTemplate<String, String> kafka;
    private final ObjectMapper objectMapper;

    public KafkaOrderEventPublisher(KafkaTemplate<String, String> kafka,
                                    ObjectMapper objectMapper) {
        this.kafka = kafka;
        this.objectMapper = objectMapper;
    }

    @Override
    public void send(OrderCreatedEvent event) {
        publish("OrderCreated", event.orderId(), event);
    }

    @Override
    public void send(OrderPaidEvent event) {
        publish("OrderPaid", event.orderId(), event);
    }

    @Override
    public void send(OrderCancelledEvent event) {
        publish("OrderCancelled", event.orderId(), event);
    }

    /**
     * Опубликовать событие, дождавшись подтверждения брокера
     * (acks=all, delivery.timeout.ms=10s, retries=5 внутри него).
     *
     * <p>Метод блокирующий: вызывается из relay (фоновая scheduled-задача),
     * не из бизнес-транзакции и не из REST-тредов.
     *
     * @throws EventPublishException брокер не подтвердил (таймаут/ошибка)
     *         — relay обработает: retry с backoff / FAILED.
     */
    private void publish(String name, UUID orderId, Object event) {
        String payload;
        try {
            payload = objectMapper.writeValueAsString(event);
        } catch (JsonProcessingException e) {
            throw new EventPublishException("Cannot serialize " + name + " for orderId=" + orderId
                    + ": " + e.getMessage(), e);
        }
        try {
            // .get() ждёт полный delivery producer'а (с retry внутри
            // delivery.timeout): возврат = подтверждение брокера (acks=all)
            SendResult<String, String> result = kafka
                    .send(KafkaConstants.ORDERS_EVENTS_TOPIC, orderId.toString(), payload)
                    .get();
            log.info("{} published to {} for orderId={} (broker ack, offset={})",
                    name, KafkaConstants.ORDERS_EVENTS_TOPIC, orderId,
                    result.getRecordMetadata().offset());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new EventPublishException("Interrupted while publishing " + name
                    + " for orderId=" + orderId, e);
        } catch (ExecutionException e) {
            // TimeoutException (delivery timeout) или broker error
            throw new EventPublishException(name + " not acknowledged by broker for orderId="
                    + orderId + ": " + e.getMessage(), e);
        }
    }
}
