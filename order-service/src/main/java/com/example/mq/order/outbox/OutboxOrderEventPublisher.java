package com.example.mq.order.outbox;

import com.example.mq.common.OrderCancelledEvent;
import com.example.mq.common.OrderConfirmedEvent;
import com.example.mq.common.OrderCreatedEvent;
import com.example.mq.common.OrderFailedEvent;
import com.example.mq.common.OrderPaidEvent;
import com.example.mq.order.persistence.OutboxEntryRepository;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.example.mq.common.errors.EventPublishException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import java.util.UUID;

/**
 * Этап 7 (transactional outbox): реализация {@link com.example.mq.order.events.OrderEventPublisher}
 * для Kafka-режима.
 *
 * <p><b>Ключевое отличие от этапа 5:</b> метод НЕ публикует событие в Kafka.
 * Он записывает событие в таблицу {@code outbox} — в ТУЖЕ транзакцию, что и
 * вызвавшая его бизнес-операция (OrderService.createOrder/handlePaymentCompleted/
 * cancelOrder — все {@code @Transactional}; propagation REQUIRED).
 *
 * <p>Последствия:
 * <ul>
 *   <li>бизнес-транзакция больше не «знает» о брокере: крах между commit
 *       и публикацией, неподтверждённая публикация и dual write
 *       «заказ в БД, события нет» перестают существовать;</li>
 *   <li>опубликовано ли событие — вопрос relay'я ({@link OutboxRelay}):
 *       он читает PENDING-записи и публикует их в Kafka (at-least-once,
 *       дубли гасит идемпотентность consumer'а, этап 6).</li>
 * </ul>
 *
 * <p>В RabbitMQ-режиме (дефолт) активен старый
 * {@link com.example.mq.order.events.RabbitOrderEventPublisher} (этап 3,
 * publisher confirms) — outbox в этом этапе накрывает Kafka-путь;
 * паттерн транспорта-агностичен и применим к RabbitMQ-режиму так же.
 */
@Component
@ConditionalOnProperty(prefix = "app.kafka", name = "enabled", havingValue = "true")
public class OutboxOrderEventPublisher implements com.example.mq.order.events.OrderEventPublisher {

    private static final Logger log = LoggerFactory.getLogger(OutboxOrderEventPublisher.class);

    private final OutboxEntryRepository outbox;
    private final ObjectMapper objectMapper;

    public OutboxOrderEventPublisher(OutboxEntryRepository outbox, ObjectMapper objectMapper) {
        this.outbox = outbox;
        this.objectMapper = objectMapper;
    }

    @Override
    public void publishOrderCreated(OrderCreatedEvent event) {
        write(OutboxEventType.ORDER_CREATED, event.orderId(), event);
    }

    @Override
    public void publishOrderPaid(OrderPaidEvent event) {
        write(OutboxEventType.ORDER_PAID, event.orderId(), event);
    }

    @Override
    public void publishOrderCancelled(OrderCancelledEvent event) {
        write(OutboxEventType.ORDER_CANCELLED, event.orderId(), event);
    }

    @Override
    public void publishOrderFailed(OrderFailedEvent event) {
        write(OutboxEventType.ORDER_FAILED, event.orderId(), event);
    }

    @Override
    public void publishOrderConfirmed(OrderConfirmedEvent event) {
        write(OutboxEventType.ORDER_CONFIRMED, event.orderId(), event);
    }

    /**
     * Запись в outbox в рамках текущей бизнес-транзакции. Откатится вместе
     * с ней, если бизнес-операция не дойдёт до commit (и наоборот: запись
     * есть только если бизнес-данные закоммичены).
     */
    private void write(OutboxEventType type, UUID orderId, Object event) {
        String payload;
        try {
            payload = objectMapper.writeValueAsString(event);
        } catch (JsonProcessingException e) {
            // не сериализовали — не пишем «половинчатое» событие;
            // транзакция откатится, бизнес-операция тоже
            throw new EventPublishException("Cannot serialize " + type + " to outbox payload: "
                    + e.getMessage(), e);
        }
        outbox.save(OutboxEntry.forOrder(orderId, type, payload));
        log.info("Outbox: {} queued for orderId={} (published by relay, not by this transaction)",
                type, orderId);
    }
}
