-- audit-service (этап 4): журнал копий всех событий (fanout exchange).
-- id = eventId события (уникален у каждого producer'а).
CREATE TABLE audit_entries (
    id              UUID PRIMARY KEY,
    type            VARCHAR(256) NOT NULL,
    correlation_id  VARCHAR(64),
    payload         TEXT         NOT NULL,
    occurred_at     TIMESTAMPTZ,
    received_at     TIMESTAMPTZ  NOT NULL
);

CREATE INDEX idx_audit_entries_correlation_id ON audit_entries (correlation_id);
CREATE INDEX idx_audit_entries_type ON audit_entries (type);
CREATE INDEX idx_audit_entries_received_at ON audit_entries (received_at DESC);
