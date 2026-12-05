package com.example.mq.common;

import com.example.mq.common.EventEnvelopeCodec.HasEventMeta;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/**
 * Доменное событие «заказ оплачен» (производитель — order-service,
 * после обработки PaymentCompleted; потребитель — notification-service).
 *
 * correlationId переносится из PaymentCompletedEvent — один и тот же
 * идентификатор проходит весь путь сценария.
 *
 * <p>v1 — единственная версия (этап 8D: eventVersion добавлен, схема
 * с тех пор не менялась).
 */
public record OrderPaidEvent(
        UUID eventId,
        Integer eventVersion,
        UUID orderId,
        BigDecimal amount,
        Instant occurredAt,
        String correlationId) implements HasEventMeta {

    public static final int CURRENT_VERSION = 1;

    public static OrderPaidEvent forOrder(UUID orderId, BigDecimal amount, String correlationId) {
        return new OrderPaidEvent(UUID.randomUUID(), CURRENT_VERSION, orderId, amount,
                Instant.now(), correlationId);
    }
}
