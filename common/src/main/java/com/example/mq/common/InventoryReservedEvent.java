package com.example.mq.common;

import java.time.Instant;
import java.util.UUID;

/**
 * Доменное событие «товар зарезервирован» (производитель — inventory-service).
 *
 * Этап 4: функциональных потребителей не было (только копия в audit-service
 * через fanout exchange). Этап 8 (saga): потребитель — order-service —
 * переводит заказ PAID -> CONFIRMED только после этого события.
 *
 * productId/quantity (этап 8): что именно зарезервировано.
 */
public record InventoryReservedEvent(
        UUID eventId,
        UUID orderId,
        String productId,
        Integer quantity,
        Instant occurredAt,
        String correlationId) {

    /** Этап 8: канонический конструктор — с товаром и количеством. */
    public static InventoryReservedEvent forOrder(UUID orderId, String productId,
                                                  Integer quantity, String correlationId) {
        return new InventoryReservedEvent(UUID.randomUUID(), orderId,
                productId, quantity == null ? 1 : quantity,
                Instant.now(), correlationId);
    }

    /** Наследие этапа 4: без productId/quantity. */
    public static InventoryReservedEvent forOrder(UUID orderId, String correlationId) {
        return forOrder(orderId, null, null, correlationId);
    }
}
