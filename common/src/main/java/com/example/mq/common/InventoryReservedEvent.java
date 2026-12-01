package com.example.mq.common;

import java.time.Instant;
import java.util.UUID;

/**
 * Доменное событие «товар зарезервирован» (производитель — inventory-service;
 * в текущей топологии функциональных потребителей нет — только копия
 * в audit-service через fanout exchange). Передаётся через RabbitMQ в JSON.
 */
public record InventoryReservedEvent(
        UUID eventId,
        UUID orderId,
        Instant occurredAt,
        String correlationId) {

    public static InventoryReservedEvent forOrder(UUID orderId, String correlationId) {
        return new InventoryReservedEvent(UUID.randomUUID(), orderId,
                Instant.now(), correlationId);
    }
}
