package com.example.mq.order.domain;

import com.example.mq.common.PaymentCompletedEvent;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.time.Instant;
import java.util.UUID;

/**
 * Этап 6 (идемпотентность): маркер «событие PaymentCompleted с таким
 * eventId обработано».
 *
 * <p>Каждый eventId хранится ровно один раз (первичный ключ = unique-
 * ограничение). Маркер вставляется в ОДНОЙ транзакции с бизнес-операцией
 * (CREATED -> PAID + OrderPaid): либо оба закоммичатся, либо ни одно —
 * «окон» между обработкой и маркером, в которых можно упасть, не остаётся.
 * См. README «Этап 6».
 */
@Entity
@Table(name = "processed_payment_events")
public class ProcessedPaymentEvent {

    /** Idempotency key: eventId события PaymentCompleted. */
    @Id
    private UUID eventId;

    @Column(name = "order_id", nullable = false)
    private UUID orderId;

    @Column(name = "payment_id", nullable = false)
    private UUID paymentId;

    @Column(name = "processed_at", nullable = false)
    private Instant processedAt;

    protected ProcessedPaymentEvent() {
        // для JPA
    }

    private ProcessedPaymentEvent(UUID eventId, UUID orderId, UUID paymentId, Instant processedAt) {
        this.eventId = eventId;
        this.orderId = orderId;
        this.paymentId = paymentId;
        this.processedAt = processedAt;
    }

    public static ProcessedPaymentEvent of(PaymentCompletedEvent event) {
        return new ProcessedPaymentEvent(
                event.eventId(), event.orderId(), event.paymentId(), Instant.now());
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
