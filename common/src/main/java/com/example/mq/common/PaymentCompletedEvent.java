package com.example.mq.common;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/**
 * Доменное событие «платёж проведён» (производитель — payment-service,
 * потребители — order-service [PAID] и inventory-service [резерв товара],
 * с этапа 8 оба по Kafka).
 *
 * correlationId переносится из OrderCreatedEvent — так один и тот же
 * идентификатор проходит весь путь сценария.
 *
 * productId/quantity (этап 8): перенос из OrderCreatedEvent — inventory-service
 * резервирует именно ЭТОТ товар в этом количестве (в RabbitMQ-режиме этапа 4
 * inventory читал OrderCreated напрямую; в Kafka-сценарии оплата предшествует
 * резерву, и «что резервировать» событие платежа обязано знать само).
 */
public record PaymentCompletedEvent(
        UUID eventId,
        UUID paymentId,
        UUID orderId,
        BigDecimal amount,
        String productId,
        Integer quantity,
        Instant occurredAt,
        String correlationId) {

    /** Этап 8: канонический конструктор — с товаром и количеством. */
    public static PaymentCompletedEvent forPayment(UUID paymentId, UUID orderId,
                                                   BigDecimal amount, String productId,
                                                   Integer quantity, String correlationId) {
        return new PaymentCompletedEvent(UUID.randomUUID(), paymentId, orderId, amount,
                productId, quantity == null ? 1 : quantity,
                Instant.now(), correlationId);
    }

    /** Наследие этапов 3-7: без productId/quantity. */
    public static PaymentCompletedEvent forPayment(UUID paymentId, UUID orderId,
                                                   BigDecimal amount, String correlationId) {
        return forPayment(paymentId, orderId, amount, null, null, correlationId);
    }
}
