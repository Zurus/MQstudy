package com.example.mq.inventory.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.time.Instant;
import java.util.UUID;

/**
 * Этап 8B: маркер «событие с таким eventId обработано» — техническая
 * дедупликация consumer'а inventory-service (механика этапа 6).
 *
 * <p>Каждый eventId хранится ровно ОДИН раз (первичный ключ = unique-
 * ограничение). Маркер вставляется в ОДНОЙ транзакции с бизнес-операцией
 * (запись reservations + движение остатка + публикация события): либо всё
 * закоммичится, либо ничего.
 *
 * <p>Два уровня защиты (README «Этап 8B»):
 * <ul>
 *   <li><b>технический</b> — этот маркер (eventId): redelivery той же
 *       Kafka-записи не перерабатывается;</li>
 *   <li><b>бизнес</b> — unique(order_id, product_id) на reservations:
 *       событие с НОВЫМ eventId на тот же заказ+товар не создаёт
 *       второго резерва.</li>
 * </ul>
 */
@Entity
@Table(name = "processed_events")
public class ProcessedEvent {

    /** Idempotency key: eventId события (PaymentCompleted / OrderCreated). */
    @Id
    private UUID eventId;

    /** Тип события (для инспекции: PAYMENT_COMPLETED / ORDER_CREATED). */
    @Column(name = "event_type", nullable = false, length = 32)
    private String eventType;

    @Column(name = "order_id", nullable = false)
    private UUID orderId;

    @Column(name = "processed_at", nullable = false)
    private Instant processedAt;

    protected ProcessedEvent() {
        // для JPA
    }

    private ProcessedEvent(UUID eventId, String eventType, UUID orderId, Instant processedAt) {
        this.eventId = eventId;
        this.eventType = eventType;
        this.orderId = orderId;
        this.processedAt = processedAt;
    }

    public static ProcessedEvent of(UUID eventId, String eventType, UUID orderId) {
        return new ProcessedEvent(eventId, eventType, orderId, Instant.now());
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
}
