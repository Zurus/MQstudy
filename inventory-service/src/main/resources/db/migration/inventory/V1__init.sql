-- inventory-service (этап 4): резерв товара по OrderCreated.
-- id = orderId: один заказ — одна запись, идемпотентная обработка дублей.
CREATE TABLE reservations (
    id              UUID PRIMARY KEY,
    status          VARCHAR(32)  NOT NULL CHECK (status IN ('RESERVED', 'FAILED')),
    failure_reason  VARCHAR(256),
    correlation_id  VARCHAR(64)  NOT NULL,
    created_at      TIMESTAMPTZ  NOT NULL,
    updated_at      TIMESTAMPTZ  NOT NULL
);

CREATE INDEX idx_reservations_correlation_id ON reservations (correlation_id);
