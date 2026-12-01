package com.example.mq.audit.api;

import com.example.mq.audit.domain.AuditEntry;

import java.time.Instant;
import java.util.UUID;

public record AuditResponse(
        UUID id,
        String type,
        String correlationId,
        String payload,
        Instant occurredAt,
        Instant receivedAt) {

    public static AuditResponse from(AuditEntry e) {
        return new AuditResponse(e.getId(), e.getType(), e.getCorrelationId(),
                e.getPayload(), e.getOccurredAt(), e.getReceivedAt());
    }
}
