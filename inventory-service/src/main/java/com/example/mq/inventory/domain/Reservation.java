package com.example.mq.inventory.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.time.Instant;
import java.util.UUID;

/**
 * Резерв товара (минимальная модель для этапа 4): один заказ — одна запись.
 * id записи = orderId (удобно для идемпотентной обработки дублей события).
 */
@Entity
@Table(name = "reservations")
public class Reservation {

    @Id
    private UUID id;

    @Column(nullable = false)
    private ReservationStatus status;

    /** Причина отказа (статус FAILED): нет на складе, сбой симулятора и т.п. */
    @Column(name = "failure_reason", length = 256)
    private String failureReason;

    /** Сквозной id сценария (из события). */
    @Column(name = "correlation_id", nullable = false, length = 64)
    private String correlationId;

    @Column(name = "created_at", nullable = false)
    private Instant createdAt;

    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;

    protected Reservation() {
        // для JPA
    }

    private Reservation(UUID id, ReservationStatus status, String failureReason,
                        String correlationId, Instant createdAt, Instant updatedAt) {
        this.id = id;
        this.status = status;
        this.failureReason = failureReason;
        this.correlationId = correlationId;
        this.createdAt = createdAt;
        this.updatedAt = updatedAt;
    }

    public static Reservation reserved(UUID orderId, String correlationId) {
        Instant now = Instant.now();
        return new Reservation(orderId, ReservationStatus.RESERVED, null, correlationId, now, now);
    }

    public static Reservation failed(UUID orderId, String reason, String correlationId) {
        Instant now = Instant.now();
        return new Reservation(orderId, ReservationStatus.FAILED, reason, correlationId, now, now);
    }

    public UUID getId() {
        return id;
    }

    public ReservationStatus getStatus() {
        return status;
    }

    public String getFailureReason() {
        return failureReason;
    }

    public String getCorrelationId() {
        return correlationId;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }

    public Instant getUpdatedAt() {
        return updatedAt;
    }
}
