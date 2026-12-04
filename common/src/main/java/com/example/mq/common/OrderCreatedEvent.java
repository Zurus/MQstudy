package com.example.mq.common;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/**
 * Доменное событие «заказ создан» (производитель — order-service,
 * потребители — payment-service, inventory-service (Kafka-режим, этап 8)).
 *
 * correlationId — сквозной идентификатор сценария: берётся из заголовка
 * X-Correlation-Id входящего HTTP-запроса или генерируется, если заголовка нет.
 *
 * productId/quantity (этап 8, saga): заказ — это заказ КОНКРЕТНОГО товара;
 * payment-service переносит эти поля в PaymentCompleted, по ним
 * inventory-service резервирует товар.
 */
public record OrderCreatedEvent(
        UUID eventId,
        UUID orderId,
        String customerId,
        BigDecimal amount,
        String productId,
        Integer quantity,
        Instant occurredAt,
        String correlationId) {

    /** Этап 8: канонический конструктор — с товаром и количеством. */
    public static OrderCreatedEvent forOrder(UUID orderId, String customerId,
                                             BigDecimal amount, String productId,
                                             Integer quantity, String correlationId) {
        return new OrderCreatedEvent(UUID.randomUUID(), orderId, customerId, amount,
                productId, quantity == null ? 1 : quantity,
                Instant.now(), correlationId);
    }

    /** Наследие этапов 2-7 (тесты/демо без товара): без productId/quantity. */
    public static OrderCreatedEvent forOrder(UUID orderId, String customerId,
                                             BigDecimal amount, String correlationId) {
        return forOrder(orderId, customerId, amount, null, null, correlationId);
    }
}
