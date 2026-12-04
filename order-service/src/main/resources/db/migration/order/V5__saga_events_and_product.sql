-- Этап 8 (saga):
-- 1) Маркеры обработанных saga-событий (InventoryReserved / InventoryFailed /
--    PaymentRefunded) — идемпотентность consumer'а order-service.
--    event_id = PK: eventId события обрабатывается ОДИН раз; повторная
--    доставка (Kafka at-least-once) не запускает вторую компенсацию.
--    Вставляется в той же транзакции, что и смена статуса заказа (+ публикация
--    компенсирующего события через outbox).
CREATE TABLE processed_saga_events (
    event_id     UUID        NOT NULL,
    event_type   VARCHAR(32) NOT NULL,
    order_id     UUID        NOT NULL,
    processed_at TIMESTAMP   NOT NULL,
    CONSTRAINT pk_processed_saga_events PRIMARY KEY (event_id)
);

CREATE INDEX idx_processed_saga_events_order ON processed_saga_events (order_id);

-- 2) Этап 8: заказ — заказ КОНКРЕТНОГО товара. inventory-service резервирует
--    именно его (productId/quantity идут в OrderCreated -> PaymentCompleted).
ALTER TABLE orders ADD COLUMN product_id VARCHAR(64);
ALTER TABLE orders ADD COLUMN quantity   INTEGER NOT NULL DEFAULT 1;
