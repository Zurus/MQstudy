-- Этап 6 (идемпотентность): маркеры обработанных событий PaymentCompleted.
--
-- Каждый eventId хранится ровно ОДИН раз: первичный ключ по event_id — это
-- unique-ограничение. Маркер вставляется в ОДНОЙ транзакции с бизнес-операцией
-- (CREATED -> PAID + публикация OrderPaid): либо оба закоммичатся, либо ни одно.
--
-- Повторная доставка того же eventId (Kafka at-least-once) не перерабатывается:
-- либо existsByEventId() = true (типичный случай, проверка), либо в
-- конкурентной гонке БД вернёт unique_violation (защита, не проверка).
-- См. README «Этап 6».
CREATE TABLE processed_payment_events (
    event_id     UUID PRIMARY KEY,          -- unique-ограничение на eventId
    order_id     UUID NOT NULL,
    payment_id   UUID NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX idx_processed_payment_events_order_id
    ON processed_payment_events (order_id);
