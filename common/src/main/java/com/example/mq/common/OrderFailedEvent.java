package com.example.mq.common;

import com.example.mq.common.EventEnvelopeCodec.HasEventMeta;

import java.time.Instant;
import java.util.UUID;

/**
 * Доменное событие «заказ не может быть завершён» (производитель —
 * order-service; этап 8, saga).
 *
 * Публикуется, когда saga упала ДО оплаты (заказ ещё CREATED, платить нечего
 * возвращать): InventoryFailed приходит на заказ без Completed-платежа —
 * заказ переводится в FAILED, компенсация платежа не нужна.
 *
 * reason — причина (из InventoryFailed): пригодна для логов, UI и аудита.
 *
 * <p>v1 — единственная версия (этап 8D: eventVersion добавлен, схема
 * с тех пор не менялась).
 */
public record OrderFailedEvent(
        UUID eventId,
        Integer eventVersion,
        UUID orderId,
        String reason,
        Instant occurredAt,
        String correlationId) implements HasEventMeta {

    public static final int CURRENT_VERSION = 1;

    public static OrderFailedEvent forOrder(UUID orderId, String reason, String correlationId) {
        return new OrderFailedEvent(UUID.randomUUID(), CURRENT_VERSION, orderId, reason,
                Instant.now(), correlationId);
    }
}
