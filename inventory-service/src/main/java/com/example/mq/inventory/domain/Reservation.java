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
 * Резерв товара (этап 4; расширен в этапе 8 — saga).
 *
 * <p>Один заказ — одна запись: {@code id} = {@code orderId} (PK). Это
 * «бизнес-уровень» идемпотентности: повтор OrderCreated/PaymentCompleted
 * на уже зарезервированный (или FAILED) заказ не создаёт второй резерв.
 *
 * <p>Этап 8: добавлены {@code productId} и {@code quantity} — какой именно
 * товар и в каком количестве зарезервирован (из OrderCreated/PaymentCompleted).
 * Статусы: RESERVED / FAILED (этап 4) и RELEASED (этап 8 — снятие резерва).
 */
@Entity
@Table(name = "reservations")
public class Reservation {

    @Id
    private UUID id;

    /**
     * Этап 8B: бизнес-ключ идемпотентности (order_id, product_id) —
     * unique-индекс ux_reservations_order_product (V3__reservation_business_key.sql).
     * Значение всегда равно id (PK) — столбец сделан явным, чтобы бизнес-ключ
     * был виден на уровне схемы, а не только в комментарии к PK.
     */
    @Column(name = "order_id", nullable = false)
    private UUID orderId;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    private ReservationStatus status;

    /** Этап 8: какой товар зарезервирован (строки до этапа 8 — NULL). */
    @Column(name = "product_id", length = 64)
    private String productId;

    /** Этап 8: сколько единиц (по умолчанию 1). */
    @Column(nullable = false)
    private Integer quantity;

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

    private Reservation(UUID id, ReservationStatus status, String productId, Integer quantity,
                        String failureReason, String correlationId,
                        Instant createdAt, Instant updatedAt) {
        this.id = id;
        this.orderId = id; // бизнес-ключ: один заказ — одна запись
        this.status = status;
        this.productId = productId;
        this.quantity = quantity == null ? 1 : quantity;
        this.failureReason = failureReason;
        this.correlationId = correlationId;
        this.createdAt = createdAt;
        this.updatedAt = updatedAt;
    }

    /** Этап 8: канонический конструктор — с товаром и количеством. */
    public static Reservation reserved(UUID orderId, String productId, Integer quantity,
                                       String correlationId) {
        Instant now = Instant.now();
        return new Reservation(orderId, ReservationStatus.RESERVED, productId, quantity,
                null, correlationId, now, now);
    }

    /** Этап 8: канонический конструктор отказа. */
    public static Reservation failed(UUID orderId, String productId, Integer quantity,
                                     String reason, String correlationId) {
        Instant now = Instant.now();
        return new Reservation(orderId, ReservationStatus.FAILED, productId, quantity,
                reason, correlationId, now, now);
    }

    /** Наследие этапа 4: без productId/quantity. */
    public static Reservation reserved(UUID orderId, String correlationId) {
        return reserved(orderId, null, null, correlationId);
    }

    /** Наследие этапа 4: без productId/quantity. */
    public static Reservation failed(UUID orderId, String reason, String correlationId) {
        return failed(orderId, null, null, reason, correlationId);
    }

    /** Этап 8: снятие резерва (RESERVED -> RELEASED). */
    public void release() {
        if (status != ReservationStatus.RESERVED) {
            throw new IllegalStateException(
                    "Release applies only to RESERVED reservations, current: " + status);
        }
        this.status = ReservationStatus.RELEASED;
        this.updatedAt = Instant.now();
    }

    public UUID getId() {
        return id;
    }

    /**
     * orderId: с этапа 4 id записи равен orderId (один заказ — одна запись).
     * Этап 8B: возвращается из явного столбца (бизнес-ключ unique
     * (order_id, product_id)).
     */
    public UUID getOrderId() {
        return orderId;
    }

    public ReservationStatus getStatus() {
        return status;
    }

    public String getProductId() {
        return productId;
    }

    public Integer getQuantity() {
        return quantity;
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
