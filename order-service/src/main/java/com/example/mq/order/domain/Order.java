package com.example.mq.order.domain;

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
 * Заказ (этап 8 — saga): заказ КОНКРЕТНОГО товара (productId/quantity),
 * состояние управляется событиями (см. {@link OrderStatus}).
 */
@Entity
@Table(name = "orders")
public class Order {

    @Id
    private UUID id;

    @Column(name = "customer_id", nullable = false)
    private String customerId;

    @Column(nullable = false)
    private BigDecimal amount;

    /**
     * Этап 8: какой товар заказан. inventory-service резервирует именно его.
     * Nullable в БД только ради строк до этапа 8 (старые заказы/тесты).
     */
    @Column(name = "product_id", length = 64)
    private String productId;

    /** Этап 8: сколько единиц товара (по умолчанию 1). */
    @Column(nullable = false)
    private Integer quantity;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    private OrderStatus status;

    /**
     * Сквозной id сценария (этап 4): хранится в заказе, чтобы последующие
     * события (OrderPaid, OrderCancelled) шли с тем же correlationId,
     * что и OrderCreated.
     */
    @Column(name = "correlation_id", nullable = false)
    private String correlationId;

    @Column(name = "created_at", nullable = false)
    private Instant createdAt;

    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;

    /**
     * Этап 8B: optimistic locking. Два конкурентных изменения одного
     * заказа (редоставление события, обработанное на двух экземплярах
     * сервиса) не «перетирают» друг друга: победитель записывает
     * version=N+1, проигравший получает 0 строк в
     * UPDATE ... WHERE version=N -> OptimisticLockException -> откат ->
     * редоставление, где событие уже дубликат и пропускается по маркеру.
     */
    @Version
    @Column(nullable = false)
    private Long version;

    protected Order() {
        // для JPA
    }

    private Order(UUID id, String customerId, BigDecimal amount, String productId,
                  Integer quantity, OrderStatus status, String correlationId,
                  Instant createdAt, Instant updatedAt) {
        this.id = id;
        this.customerId = customerId;
        this.amount = amount;
        this.productId = productId;
        this.quantity = quantity == null ? 1 : quantity;
        this.status = status;
        this.correlationId = correlationId;
        this.createdAt = createdAt;
        this.updatedAt = updatedAt;
    }

    /** Этап 8: канонический конструктор — заказ товара в количестве. */
    public static Order create(String customerId, BigDecimal amount, String productId,
                               Integer quantity, String correlationId) {
        Instant now = Instant.now();
        return new Order(UUID.randomUUID(), customerId, amount, productId, quantity,
                OrderStatus.CREATED, correlationId, now, now);
    }

    /** Наследие этапов 2-7 (тесты без товара). */
    public static Order create(String customerId, BigDecimal amount, String correlationId) {
        return create(customerId, amount, null, null, correlationId);
    }

    /** Наследие этапов 2-7 (unit-тесты без товара и correlationId). */
    public static Order create(String customerId, BigDecimal amount) {
        return create(customerId, amount, null, null, UUID.randomUUID().toString());
    }

    /**
     * Этап 8B: «копия на момент чтения» — заказ с заданным id и статусом.
     * Для конкурентных тестов: каждый «поток-консьюмер» читает собственный
     * экземпляр того же DB-ряда (так выглядит read-modify-write из двух
     * транзакций); гонку разрешает unique-ограничение на eventId-маркере,
     * @version здесь защищает смену статуса в БД (E2E).
     */
    public static Order readCopy(UUID id, String customerId, BigDecimal amount,
                                 OrderStatus status, String correlationId) {
        Instant now = Instant.now();
        return new Order(id, customerId, amount, null, 1, status, correlationId, now, now);
    }

    /** CREATED -> PAID (событие PaymentCompleted, этап 4). */
    public void markPaid() {
        if (status != OrderStatus.CREATED) {
            throw new IllegalStateException(
                    "Payment applies only to CREATED orders, current: " + status);
        }
        this.status = OrderStatus.PAID;
        this.updatedAt = Instant.now();
    }

    /**
     * PAID -> CONFIRMED (событие InventoryReserved, этап 8):
     * saga завершена — и оплата, и резерв товара на месте.
     */
    public void markConfirmed() {
        if (status != OrderStatus.PAID) {
            throw new IllegalStateException(
                    "Confirmation applies only to PAID orders, current: " + status);
        }
        this.status = OrderStatus.CONFIRMED;
        this.updatedAt = Instant.now();
    }

    /**
     * PAID -> CANCELLING (событие InventoryFailed, этап 8):
     * товар зарезервировать не удалось, начинаем компенсацию —
     * публикуем OrderCancelled, платёж вернёт payment-service.
     */
    public void markCancelling() {
        if (status != OrderStatus.PAID) {
            throw new IllegalStateException(
                    "Compensation cancellation applies only to PAID orders, current: " + status);
        }
        this.status = OrderStatus.CANCELLING;
        this.updatedAt = Instant.now();
    }

    /**
     * CANCELLING -> CANCELLED (событие PaymentRefunded, этап 8):
     * средства возвращены — компенсация завершена.
     * CREATED -> CANCELLED — ручная отмена (этап 4), до оплаты.
     */
    public void markCancelled() {
        if (status == OrderStatus.CANCELLED) {
            return; // идемпотентность: уже отменён
        }
        if (status != OrderStatus.CREATED && status != OrderStatus.CANCELLING) {
            throw new IllegalStateException(
                    "Cancellation applies only from CREATED or CANCELLING, current: " + status);
        }
        this.status = OrderStatus.CANCELLED;
        this.updatedAt = Instant.now();
    }

    /**
     * CREATED -> FAILED (событие InventoryFailed, этап 8):
     * saga упала ДО оплаты — компенсация платежа не нужна.
     */
    public void markFailed() {
        if (status == OrderStatus.FAILED) {
            return; // идемпотентность
        }
        if (status != OrderStatus.CREATED) {
            throw new IllegalStateException(
                    "FAILED applies only from CREATED (no payment to refund), current: " + status);
        }
        this.status = OrderStatus.FAILED;
        this.updatedAt = Instant.now();
    }

    public UUID getId() {
        return id;
    }

    public String getCustomerId() {
        return customerId;
    }

    public BigDecimal getAmount() {
        return amount;
    }

    public String getProductId() {
        return productId;
    }

    public Integer getQuantity() {
        return quantity;
    }

    public OrderStatus getStatus() {
        return status;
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

    public Long getVersion() {
        return version;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (!(o instanceof Order order)) return false;
        return id != null && id.equals(order.id);
    }

    @Override
    public int hashCode() {
        return Objects.hashCode(id);
    }
}
