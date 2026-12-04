-- Этап 8B: техническая дедупликация событий по eventId (механика этапа 6).
--
-- До 8B дедупликация inventory-service опиралась ТОЛЬКО на запись
-- reservations (PK id = orderId — бизнес-ключ). Этап 8B добавляет и второй,
-- «технический» уровень — маркер eventId в одной транзакции с бизнес-операцией
-- (запись reservations + публикация события):
--
--   * eventId = PRIMARY KEY — техническое unique-ограничение: одно и то же
--     eventId (redelivery одной и той же Kafka-записи) обрабатывается ОДИН
--     раз; конкурентная гонка двух доставок разрешается unique-ограничением
--     (проигравший получает unique_violation -> откат -> no-op);
--   * бизнес-ключ (order_id, product_id) — unique-индекс
--     ux_reservations_order_product (V3): событие с НОВЫМ eventId на тот же
--     заказ+товар не создаст второй резерв.
--
-- Маркер вставляется ДО бизнес-операции и flush()-ится немедленно:
-- нарушение unique всплывает внутри транзакции, а не на коммите.

CREATE TABLE processed_events (
    event_id     UUID        NOT NULL,
    event_type   VARCHAR(32) NOT NULL,
    order_id     UUID        NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL,
    CONSTRAINT pk_processed_events PRIMARY KEY (event_id)
);

CREATE INDEX idx_processed_events_order ON processed_events (order_id);
