package com.example.mq.common;

import com.example.mq.common.EventEnvelopeCodec.HasEventMeta;

import java.time.Instant;
import java.util.UUID;

/**
 * Доменное событие «заказ отменён» (производитель — order-service;
 * потребитель — payment-service: КОМПЕНСИРУЮЩЕЕ действие (возврат денег),
 * этап 8; до этапа 8 — только копия в audit-service через fanout).
 *
 * <p>v1 — единственная версия (этап 8D: eventVersion добавлен, схема
 * с тех пор не менялась).
 */
public record OrderCancelledEvent(
        UUID eventId,
        Integer eventVersion,
        UUID orderId,
        Instant occurredAt,
        String correlationId) implements HasEventMeta {

    public static final int CURRENT_VERSION = 1;

    public static OrderCancelledEvent forOrder(UUID orderId, String correlationId) {
        return new OrderCancelledEvent(UUID.randomUUID(), CURRENT_VERSION, orderId,
                Instant.now(), correlationId);
    }
}
