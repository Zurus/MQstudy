package com.example.mq.common;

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
 */
public record OrderFailedEvent(
        UUID eventId,
        UUID orderId,
        String reason,
        Instant occurredAt,
        String correlationId) {

    public static OrderFailedEvent forOrder(UUID orderId, String reason, String correlationId) {
        return new OrderFailedEvent(UUID.randomUUID(), orderId, reason,
                Instant.now(), correlationId);
    }
}
