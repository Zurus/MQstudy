package com.example.mq.common;

import com.example.mq.common.EventEnvelopeCodec.HasEventMeta;

import java.time.Instant;
import java.util.UUID;

/**
 * Доменное событие «товар зарезервирован» (производитель — inventory-service).
 *
 * Этап 4: функциональных потребителей не было (только копия в audit-service
 * через fanout exchange). Этап 8 (saga): потребитель — order-service —
 * переводит заказ PAID -> CONFIRMED только после этого события.
 *
 * <p>Версии схемы payload'а (этап 8D):
 * <ul>
 *   <li><b>v1</b> (этап 4): orderId;</li>
 *   <li><b>v2</b> (этап 8): + productId, quantity — что именно зарезервировано.</li>
 * </ul>
 */
public record InventoryReservedEvent(
        UUID eventId,
        Integer eventVersion,
        UUID orderId,
        String productId,
        Integer quantity,
        Instant occurredAt,
        String correlationId) implements HasEventMeta {

    /** Текущая версия схемы (этап 8: +productId/quantity). */
    public static final int CURRENT_VERSION = 2;

    /** Этап 8: канонический конструктор — с товаром и количеством. */
    public static InventoryReservedEvent forOrder(UUID orderId, String productId,
                                                  Integer quantity, String correlationId) {
        return new InventoryReservedEvent(UUID.randomUUID(), CURRENT_VERSION, orderId,
                productId, quantity == null ? 1 : quantity,
                Instant.now(), correlationId);
    }

    /**
     * Наследие этапа 4 (v1: без productId/quantity). Consumer принимает
     * диапазон [1, current] — старые сообщения обрабатываются так же,
     * как текущие (backward compatibility, этап 8D).
     */
    public static InventoryReservedEvent forOrder(UUID orderId, String correlationId) {
        return new InventoryReservedEvent(UUID.randomUUID(), 1, orderId,
                null, null, Instant.now(), correlationId);
    }
}
