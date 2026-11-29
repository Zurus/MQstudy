CREATE TABLE payments (
    id          UUID PRIMARY KEY,
    order_id    UUID NOT NULL UNIQUE,
    amount      NUMERIC(19, 2) NOT NULL CHECK (amount > 0),
    status      VARCHAR(20) NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL
);

CREATE INDEX idx_payments_order_id ON payments (order_id);
