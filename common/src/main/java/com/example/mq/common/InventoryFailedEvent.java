package com.example.mq.common;

import com.example.mq.common.EventEnvelopeCodec.HasEventMeta;

import java.time.Instant;
import java.util.UUID;

/**
 * Доменное событие «резерв товара не удалось» (производитель —
 * inventory-service; потребитель — order-service: КОМПЕНСИРУЮЩЕЕ действие,
 * этап 8; до этапа 8 — только копия в audit-service через fanout).
 *
 * reason — причина отказа (пример: «нет на складе»), пригодна для логов
 * и ручной обработки.
 *
 * <p>v1 — единственная версия (этап 8D: eventVersion добавлен, схема
 * с тех пор не менялась).
 */
public record InventoryFailedEvent(
        UUID eventId,
        Integer eventVersion,
        UUID orderId,
        String reason,
        Instant occurredAt,
        String correlationId) implements HasEventMeta {

    public static final int CURRENT_VERSION = 1;

    public static InventoryFailedEvent forOrder(UUID orderId, String reason, String correlationId) {
        return new InventoryFailedEvent(UUID.randomUUID(), CURRENT_VERSION, orderId, reason,
                Instant.now(), correlationId);
    }
}
