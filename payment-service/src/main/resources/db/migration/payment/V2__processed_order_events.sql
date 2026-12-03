-- Этап 6 (идемпотентность): маркеры обработанных событий OrderCreated.
--
-- Каждый eventId хранится ровно ОДИН раз: первичный ключ по event_id — это
-- unique-ограничение. Маркер вставляется в ОДНОЙ транзакции с бизнес-операцией
-- (создание/повтор платёжа + статус COMPLETED/FAILED): либо оба закоммичатся,
-- либо ни одно.
--
-- Повторная доставка того же eventId (Kafka at-least-once) не перерабатывается:
-- либо existsByEventId() = true (типичный случай, проверка), либо в
-- конкурентной гонке БД вернёт unique_violation (защита, не проверка).
-- payment_id nullable: маркер вставляется ДО того, как платёж известен,
-- и дописывается в той же транзакции.
-- См. README «Этап 6».
CREATE TABLE processed_order_events (
    event_id     UUID PRIMARY KEY,          -- unique-ограничение на eventId
    order_id     UUID NOT NULL,
    payment_id   UUID,
    processed_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX idx_processed_order_events_order_id
    ON processed_order_events (order_id);
