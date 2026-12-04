package com.example.mq.inventory.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.persistence.Version;

import java.time.Instant;

/**
 * Товар на складе (этап 8, saga).
 *
 * <p>Два счётчика:
 * <ul>
 *   <li>{@code availableQuantity} — сколько можно зарезервировать СЕЙЧАС;</li>
 *   <li>{@code reservedQuantity} — сколько уже «обещано» заказам
 *       (резервы с статусом RESERVED).</li>
 * </ul>
 * Резерв: available -= q, reserved += q. Снятие (RELEASED): обратно.
 *
 * <p>{@code @Version} — optimistic locking: два заказа, претендующие на
 * последний остаток товара параллельно (разные партиции Kafka!), не
 * проведут оба — проигравший получит OptimisticLockException (это
 * DataAccessException — transient), listener повторит доставку, и повтор
 * решится уже по актуальному остатку (успех или честный InventoryFailed).
 */
@Entity
@Table(name = "inventory_items")
public class InventoryItem {

    /** productId из событий заказа (бизнес-ключ). */
    @Id
    @Column(name = "product_id", length = 64)
    private String productId;

    @Column(name = "available_quantity", nullable = false)
    private int availableQuantity;

    @Column(name = "reserved_quantity", nullable = false)
    private int reservedQuantity;

    /** Optimistic locking (см. javadoc класса). */
    @Version
    @Column(nullable = false)
    private Long version;

    @Column(name = "created_at", nullable = false)
    private Instant createdAt;

    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;

    protected InventoryItem() {
        // для JPA
    }

    private InventoryItem(String productId, int availableQuantity, int reservedQuantity,
                          Long version, Instant createdAt, Instant updatedAt) {
        this.productId = productId;
        this.availableQuantity = availableQuantity;
        this.reservedQuantity = reservedQuantity;
        this.version = version;
        this.createdAt = createdAt;
        this.updatedAt = updatedAt;
    }

    public static InventoryItem of(String productId, int availableQuantity) {
        Instant now = Instant.now();
        return new InventoryItem(productId, availableQuantity, 0, 0L, now, now);
    }

    /**
     * Зарезервировать количество (вызывается в транзакции резерва).
     *
     * @throws IllegalStateException если остатка не хватает
     */
    public void reserve(int quantity) {
        if (quantity <= 0) {
            throw new IllegalStateException("Quantity must be positive: " + quantity);
        }
        if (availableQuantity < quantity) {
            throw new IllegalStateException("Not enough available stock for " + productId
                    + ": available=" + availableQuantity + ", requested=" + quantity);
        }
        availableQuantity -= quantity;
        reservedQuantity += quantity;
        updatedAt = Instant.now();
    }

    /** Снять резерв (этап 8): товар возвращается в available. */
    public void release(int quantity) {
        if (quantity <= 0) {
            throw new IllegalStateException("Quantity must be positive: " + quantity);
        }
        if (reservedQuantity < quantity) {
            throw new IllegalStateException("Not enough reserved stock for " + productId
                    + ": reserved=" + reservedQuantity + ", releasing=" + quantity);
        }
        reservedQuantity -= quantity;
        availableQuantity += quantity;
        updatedAt = Instant.now();
    }

    public String getProductId() {
        return productId;
    }

    public int getAvailableQuantity() {
        return availableQuantity;
    }

    public int getReservedQuantity() {
        return reservedQuantity;
    }

    public Long getVersion() {
        return version;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }

    public Instant getUpdatedAt() {
        return updatedAt;
    }
}
