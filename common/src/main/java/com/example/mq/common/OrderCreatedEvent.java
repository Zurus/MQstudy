package com.example.mq.common;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/**
 * Доменное событие «заказ создан» (производитель — order-service,
 * потребитель — payment-service). Передаётся через RabbitMQ в JSON.
 *
 * correlationId — сквозной идентификатор сценария: берётся из заголовка
 * X-Correlation-Id входящего HTTP-запроса или генерируется, если заголовка нет.
 */
public record OrderCreatedEvent(
        UUID eventId,
        UUID orderId,
        String customerId,
        BigDecimal amount,
        Instant occurredAt,
        String correlationId) {

    public static OrderCreatedEvent forOrder(UUID orderId, String customerId,
                                             BigDecimal amount, String correlationId) {
        return new OrderCreatedEvent(UUID.randomUUID(), orderId, customerId, amount,
                Instant.now(), correlationId);
    }
}
