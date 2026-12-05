package com.example.mq.order.outbox;

import com.example.mq.common.OrderCancelledEvent;
import com.example.mq.common.OrderConfirmedEvent;
import com.example.mq.common.OrderCreatedEvent;
import com.example.mq.common.OrderFailedEvent;
import com.example.mq.common.OrderPaidEvent;

/**
 * Этап 7 (transactional outbox): типы событий, которые order-service
 * публикует через outbox (Kafka-режим). Расширен в этапе 8 (saga).
 *
 * <p>Класс события хранится в перечислении: relay знает, в какой тип
 * десериализовать payload из таблицы, не полагаясь на «магию» JSON.
 */
public enum OutboxEventType {

    ORDER_CREATED(OrderCreatedEvent.class),
    ORDER_PAID(OrderPaidEvent.class),
    ORDER_CANCELLED(OrderCancelledEvent.class),
    /** Этап 8: saga упала до оплаты — компенсация платежа не нужна. */
    ORDER_FAILED(OrderFailedEvent.class),
    /** Этап 8D: новый тип события (OrderConfirmed, v1). */
    ORDER_CONFIRMED(OrderConfirmedEvent.class);

    private final Class<?> eventClass;

    OutboxEventType(Class<?> eventClass) {
        this.eventClass = eventClass;
    }

    public Class<?> getEventClass() {
        return eventClass;
    }
}
