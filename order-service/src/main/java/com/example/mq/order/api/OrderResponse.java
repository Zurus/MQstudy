package com.example.mq.order.api;

import com.example.mq.order.domain.OrderStatus;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

public record OrderResponse(
        UUID id,
        String customerId,
        BigDecimal amount,
        String productId,
        Integer quantity,
        OrderStatus status,
        String correlationId,
        Instant createdAt,
        Instant updatedAt) {
}
