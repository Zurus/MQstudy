package com.example.mq.inventory.api;

import com.example.mq.inventory.domain.Reservation;
import com.example.mq.inventory.domain.ReservationStatus;

import java.time.Instant;
import java.util.UUID;

public record ReservationResponse(
        UUID id,
        UUID orderId,
        ReservationStatus status,
        String productId,
        Integer quantity,
        String failureReason,
        String correlationId,
        Instant createdAt,
        Instant updatedAt) {

    public static ReservationResponse from(Reservation r) {
        return new ReservationResponse(r.getId(), r.getOrderId(), r.getStatus(),
                r.getProductId(), r.getQuantity(), r.getFailureReason(),
                r.getCorrelationId(), r.getCreatedAt(), r.getUpdatedAt());
    }
}
