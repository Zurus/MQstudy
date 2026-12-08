package com.example.mq.order.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.time.Instant;
import java.util.UUID;

/**
 * Этап 8 (saga): маркер «событие с таким eventId обработано» — общее
 * хранилище для saga-событий (InventoryReserved, InventoryFailed,
 * PaymentRefunded).
 *
 * <p>Каждый eventId хранится ровно ОДИН раз (первичный ключ = unique-
 * ограничение). Маркер вставляется в ОДНОЙ транзакции с бизнес-операцией
 * (смена статуса заказа + публикация компенсирующего события): либо оба
 * закоммичатся, либо ни одно. Это и есть идемпотентность consumer'а:
 * повторная доставка того же eventId (Kafka at-least-once) НЕ запускает
 * вторую компенсацию и не создаёт побочных эффектов.
 *
 * <p>Почему отдельная таблица (а не processed_payment_events): типы событий
 * разные (нет paymentId), eventId у каждого события свой — общий PK по
 * eventId работает для всех трёх.
 */
@Entity
@Table(name = "processed_saga_events")
public class ProcessedSagaEvent {

    /** Idempotency key: eventId события (InventoryReserved/InventoryFailed/PaymentRefunded). */
    @Id
    private UUID eventId;

    /** Тип события (для инспекции: INVENTORY_RESERVED и т.п.). */
    @Column(name = "event_type", nullable = false, length = 32)
    private String eventType;

    @Column(name = "order_id", nullable = false)
    private UUID orderId;

    @Column(name = "processed_at", nullable = false)
    private Instant processedAt;

    /**
     * Этап 10: причина saga-компенсации (для маркера INVENTORY_FAILED —
     * причина из InventoryFailed, например "out_of_stock"). Nullable:
     * у других типов событий причины нет. Используется при завершении
     * компенсации (PaymentRefunded), чтобы метрика
     * mq.saga.compensations{phase=completed} несла тот же reason, что и
     * {phase=initiated} (счёт «висящих» компенсаций по причинам).
     */
    @Column(name = "reason", length = 64)
    private String reason;

    protected ProcessedSagaEvent() {
        // для JPA
    }

    private ProcessedSagaEvent(UUID eventId, String eventType, UUID orderId, Instant processedAt) {
        this(eventId, eventType, orderId, processedAt, null);
    }

    private ProcessedSagaEvent(UUID eventId, String eventType, UUID orderId, Instant processedAt,
                               String reason) {
        this.eventId = eventId;
        this.eventType = eventType;
        this.orderId = orderId;
        this.processedAt = processedAt;
        this.reason = reason;
    }

    public static ProcessedSagaEvent of(UUID eventId, String eventType, UUID orderId) {
        return new ProcessedSagaEvent(eventId, eventType, orderId, Instant.now());
    }

    /** Этап 10: маркер с причиной (INVENTORY_FAILED -> причина сбоя). */
    public static ProcessedSagaEvent of(UUID eventId, String eventType, UUID orderId, String reason) {
        return new ProcessedSagaEvent(eventId, eventType, orderId, Instant.now(), reason);
    }

    public UUID getEventId() {
        return eventId;
    }

    public String getEventType() {
        return eventType;
    }

    public UUID getOrderId() {
        return orderId;
    }

    public Instant getProcessedAt() {
        return processedAt;
    }

    public String getReason() {
        return reason;
    }
}
