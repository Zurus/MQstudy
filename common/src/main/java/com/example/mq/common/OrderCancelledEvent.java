package com.example.mq.common;

import java.time.Instant;
import java.util.UUID;

/**
 * Доменное событие «заказ отменён» (производитель — order-service;
 * в текущей топологии функциональных потребителей нет — только копия
 * в audit-service через fanout exchange). Передаётся через RabbitMQ в JSON.
 */
public record OrderCancelledEvent(
        UUID eventId,
        UUID orderId,
        Instant occurredAt,
        String correlationId) {

    public static OrderCancelledEvent forOrder(UUID orderId, String correlationId) {
        return new OrderCancelledEvent(UUID.randomUUID(), orderId,
                Instant.now(), correlationId);
    }
}
