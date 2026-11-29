package com.example.mq.common;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/**
 * Доменное событие «платёж проведён» (производитель — payment-service,
 * потребитель — order-service). Передаётся через RabbitMQ в JSON.
 *
 * correlationId переносится из OrderCreatedEvent — так один и тот же
 * идентификатор проходит весь путь сценария.
 */
public record PaymentCompletedEvent(
        UUID eventId,
        UUID paymentId,
        UUID orderId,
        BigDecimal amount,
        Instant occurredAt,
        String correlationId) {

    public static PaymentCompletedEvent forPayment(UUID paymentId, UUID orderId,
                                                   BigDecimal amount, String correlationId) {
        return new PaymentCompletedEvent(UUID.randomUUID(), paymentId, orderId, amount,
                Instant.now(), correlationId);
    }
}
