package com.example.mq.common;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/**
 * Доменное событие «заказ оплачен» (производитель — order-service,
 * после обработки PaymentCompleted; потребитель — notification-service).
 * Передаётся через RabbitMQ в JSON.
 *
 * correlationId переносится из PaymentCompletedEvent — один и тот же
 * идентификатор проходит весь путь сценария.
 */
public record OrderPaidEvent(
        UUID eventId,
        UUID orderId,
        BigDecimal amount,
        Instant occurredAt,
        String correlationId) {

    public static OrderPaidEvent forOrder(UUID orderId, BigDecimal amount, String correlationId) {
        return new OrderPaidEvent(UUID.randomUUID(), orderId, amount,
                Instant.now(), correlationId);
    }
}
