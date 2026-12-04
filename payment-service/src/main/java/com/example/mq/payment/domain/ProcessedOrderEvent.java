package com.example.mq.payment.domain;

import com.example.mq.common.OrderCreatedEvent;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.time.Instant;
import java.util.UUID;

/**
 * Этап 6 (идемпотентность): маркер «событие OrderCreated с таким eventId
 * обработано».
 *
 * <p>Каждый eventId хранится ровно один раз (первичный ключ = unique-
 * ограничение). Маркер вставляется в ОДНОЙ транзакции с бизнес-операцией
 * (платёж COMPLETED/FAILED): либо оба закоммичатся, либо ни одно.
 * payment_id nullable: маркер вставляется ДО того, как платёж известен
 * (чтобы unique-ограничение на eventId успело разрешить конкурентную гонку
 * до вызова платёжного шлюза), и дописывается в той же транзакции.
 * См. README «Этап 6».
 */
@Entity
@Table(name = "processed_order_events")
public class ProcessedOrderEvent {

    /** Idempotency key: eventId события OrderCreated. */
    @Id
    private UUID eventId;

    @Column(name = "order_id", nullable = false)
    private UUID orderId;

    /** Дописывается в той же транзакции, когда платёж становится известен. */
    @Column(name = "payment_id")
    private UUID paymentId;

    @Column(name = "processed_at", nullable = false)
    private Instant processedAt;

    protected ProcessedOrderEvent() {
        // для JPA
    }

    private ProcessedOrderEvent(UUID eventId, UUID orderId, Instant processedAt) {
        this.eventId = eventId;
        this.orderId = orderId;
        this.processedAt = processedAt;
    }

    public static ProcessedOrderEvent of(OrderCreatedEvent event) {
        return new ProcessedOrderEvent(event.eventId(), event.orderId(), Instant.now());
    }

    /** Этап 8: общий конструктор (для OrderCancelled и других событий потока). */
    public static ProcessedOrderEvent of(UUID eventId, UUID orderId) {
        return new ProcessedOrderEvent(eventId, orderId, Instant.now());
    }

    public void setPaymentId(UUID paymentId) {
        this.paymentId = paymentId;
    }

    public UUID getEventId() {
        return eventId;
    }

    public UUID getOrderId() {
        return orderId;
    }

    public UUID getPaymentId() {
        return paymentId;
    }

    public Instant getProcessedAt() {
        return processedAt;
    }
}
