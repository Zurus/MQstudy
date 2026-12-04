package com.example.mq.payment.domain;

import com.example.mq.common.PaymentStatus;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.persistence.Version;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

/**
 * Платёж за заказ.
 * Этап 1: платёж обрабатывается синхронно в рамках одного REST-вызова,
 * поэтому PENDING существует только как промежуточное состояние до complete()/fail().
 */
@Entity
@Table(name = "payments")
public class Payment {

    @Id
    private UUID id;

    @Column(name = "order_id", nullable = false, unique = true)
    private UUID orderId;

    @Column(nullable = false)
    private BigDecimal amount;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    private PaymentStatus status;

    @Column(name = "created_at", nullable = false)
    private Instant createdAt;

    /**
     * Этап 8B: optimistic locking. Гонка двух OrderCancelled (редоставление
     * на двух экземплярах) за перевод COMPLETED -> REFUNDED не «перетирает»
     * возвраты: проигравший UPDATE ... WHERE version=N получает 0 строк ->
     * OptimisticLockException -> откат -> redelivery -> dубликат по маркеру
     * eventId -> no-op. Деньги возвращаются ровно один раз.
     */
    @Version
    @Column(nullable = false)
    private Long version;

    protected Payment() {
        // для JPA
    }

    private Payment(UUID id, UUID orderId, BigDecimal amount, PaymentStatus status, Instant createdAt) {
        this.id = id;
        this.orderId = orderId;
        this.amount = amount;
        this.status = status;
        this.createdAt = createdAt;
    }

    public static Payment start(UUID orderId, BigDecimal amount) {
        return new Payment(UUID.randomUUID(), orderId, amount, PaymentStatus.PENDING, Instant.now());
    }

    public void complete() {
        this.status = PaymentStatus.COMPLETED;
    }

    public void fail() {
        this.status = PaymentStatus.FAILED;
    }

    /**
     * Этап 8 (saga): компенсация — возврат средств клиенту.
     * Только из COMPLETED: PENDING (ещё не списано), FAILED (не списано)
     * и REFUNDED (уже возвращено) возвращать нечего.
     */
    public void refund() {
        if (status != PaymentStatus.COMPLETED) {
            throw new IllegalStateException(
                    "Refund applies only to COMPLETED payments, current: " + status);
        }
        this.status = PaymentStatus.REFUNDED;
    }

    public UUID getId() {
        return id;
    }

    public UUID getOrderId() {
        return orderId;
    }

    public BigDecimal getAmount() {
        return amount;
    }

    public PaymentStatus getStatus() {
        return status;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (!(o instanceof Payment payment)) return false;
        return id != null && id.equals(payment.id);
    }

    @Override
    public int hashCode() {
        return Objects.hashCode(id);
    }
}
