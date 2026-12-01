package com.example.mq.audit.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.time.Instant;
import java.util.UUID;

/**
 * Запись журнала аудита (этап 4): одно сообщение из fanout-очереди — одна строка.
 * id = eventId события (каждый producer генерирует уникальный eventId;
 * если eventId в сообщении отсутствует — id строки генерируется).
 */
@Entity
@Table(name = "audit_entries")
public class AuditEntry {

    @Id
    private UUID id;

    /** Полное имя класса события (из __TypeId__) или "unknown". */
    @Column(nullable = false, length = 256)
    private String type;

    @Column(name = "correlation_id", length = 64)
    private String correlationId;

    /** Тело события в JSON (как пришло из очереди). */
    @Column(nullable = false, columnDefinition = "TEXT")
    private String payload;

    @Column(name = "occurred_at")
    private Instant occurredAt;

    @Column(name = "received_at", nullable = false)
    private Instant receivedAt;

    protected AuditEntry() {
        // для JPA
    }

    private AuditEntry(UUID id, String type, String correlationId, String payload,
                       Instant occurredAt, Instant receivedAt) {
        this.id = id;
        this.type = type;
        this.correlationId = correlationId;
        this.payload = payload;
        this.occurredAt = occurredAt;
        this.receivedAt = receivedAt;
    }

    public static AuditEntry of(UUID id, String type, String correlationId,
                                String payload, Instant occurredAt) {
        return new AuditEntry(id, type, correlationId, payload,
                occurredAt, Instant.now());
    }

    public UUID getId() {
        return id;
    }

    public String getType() {
        return type;
    }

    public String getCorrelationId() {
        return correlationId;
    }

    public String getPayload() {
        return payload;
    }

    public Instant getOccurredAt() {
        return occurredAt;
    }

    public Instant getReceivedAt() {
        return receivedAt;
    }
}
