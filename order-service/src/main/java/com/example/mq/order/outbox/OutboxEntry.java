package com.example.mq.order.outbox;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.time.Instant;
import java.util.UUID;

/**
 * Этап 7 (transactional outbox): запись outbox — «факт события, который
 * обязан быть опубликован».
 *
 * <p>Вставляется в ОДНОЙ транзакции с изменением бизнес-данных
 * (Order в orders): либо оба закоммичатся, либо ни одно — dual write
 * исчезает, потому что «двух систем» больше нет: и данные, и событие —
 * в одной PostgreSQL. Публикует запись в Kafka отдельный relay
 * ({@link OutboxRelay}) — вне бизнес-транзакции.
 *
 * <p>{@code id} — identity (монотонный): relay публикует записи в порядке
 * id, поэтому порядок событий одного заказа в топике сохраняется.
 * См. README «Этап 7».
 */
@Entity
@Table(name = "outbox")
public class OutboxEntry {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    /** Тип агрегата (для обучения — всегда "Order"; в реальном сервисе
     *  в одной outbox живут события всех агрегатов). */
    @Column(name = "aggregate_type", nullable = false)
    private String aggregateType;

    /** Id агрегата (orderId) — он же Kafka key: события одного заказа
     *  идут в одну партицию. */
    @Column(name = "aggregate_id", nullable = false)
    private UUID aggregateId;

    @Enumerated(EnumType.STRING)
    @Column(name = "event_type", nullable = false)
    private OutboxEventType eventType;

    /** JSON события (тот же контракт, что шёл бы в топике; eventId внутри). */
    @Column(name = "payload", nullable = false, columnDefinition = "TEXT")
    private String payload;

    @Column(name = "created_at", nullable = false)
    private Instant createdAt;

    /** Когда relay закоммитил успешную публикацию (null, пока PENDING). */
    @Column(name = "processed_at")
    private Instant processedAt;

    /** Сколько неудачных попыток публикации было (relay). */
    @Column(name = "retry_count", nullable = false)
    private int retryCount;

    @Enumerated(EnumType.STRING)
    @Column(name = "status", nullable = false)
    private OutboxStatus status;

    /** Когда relay может попробовать ещё раз (null = можно сейчас). */
    @Column(name = "next_retry_at")
    private Instant nextRetryAt;

    protected OutboxEntry() {
        // для JPA
    }

    private OutboxEntry(String aggregateType, UUID aggregateId, OutboxEventType eventType,
                        String payload, Instant createdAt) {
        this.aggregateType = aggregateType;
        this.aggregateId = aggregateId;
        this.eventType = eventType;
        this.payload = payload;
        this.createdAt = createdAt;
        this.status = OutboxStatus.PENDING;
    }

    /** Событие агрегата Order (все события order-service — про заказы). */
    public static OutboxEntry forOrder(UUID orderId, OutboxEventType eventType, String payload) {
        return new OutboxEntry("Order", orderId, eventType, payload, Instant.now());
    }

    /** Relay: событие опубликовано в Kafka с подтверждением брокера. */
    public void markProcessed(Instant now) {
        this.status = OutboxStatus.PROCESSED;
        this.processedAt = now;
        this.nextRetryAt = null;
    }

    /** Relay: попытка не удалась, transient-ошибка — повтор через backoff. */
    public void scheduleRetry(Instant now, long backoffMillis) {
        this.retryCount++;
        this.nextRetryAt = now.plusMillis(backoffMillis);
    }

    /** Relay: попытки исчерпаны (или payload неисправим) — FAILED.
     *  Запись НЕ удаляется: это явный сигнал «событие требует внимания». */
    public void markFailed() {
        this.status = OutboxStatus.FAILED;
        this.nextRetryAt = null;
    }

    public Long getId() {
        return id;
    }

    public String getAggregateType() {
        return aggregateType;
    }

    public UUID getAggregateId() {
        return aggregateId;
    }

    public OutboxEventType getEventType() {
        return eventType;
    }

    public String getPayload() {
        return payload;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }

    public Instant getProcessedAt() {
        return processedAt;
    }

    public int getRetryCount() {
        return retryCount;
    }

    public OutboxStatus getStatus() {
        return status;
    }

    public Instant getNextRetryAt() {
        return nextRetryAt;
    }
}
