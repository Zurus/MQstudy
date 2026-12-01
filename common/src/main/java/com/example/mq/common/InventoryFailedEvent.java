package com.example.mq.common;

import java.time.Instant;
import java.util.UUID;

/**
 * Доменное событие «резерв товара не удалось» (производитель —
 * inventory-service; в текущей топологии функциональных потребителей нет —
 * только копия в audit-service через fanout exchange).
 *
 * reason — причина отказа (пример: «нет на складе»), пригодна для логов
 * и ручной обработки.
 */
public record InventoryFailedEvent(
        UUID eventId,
        UUID orderId,
        String reason,
        Instant occurredAt,
        String correlationId) {

    public static InventoryFailedEvent forOrder(UUID orderId, String reason, String correlationId) {
        return new InventoryFailedEvent(UUID.randomUUID(), orderId, reason,
                Instant.now(), correlationId);
    }
}
