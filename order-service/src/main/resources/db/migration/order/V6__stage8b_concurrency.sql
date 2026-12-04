-- Этап 8B: конкурентная обработка и идемпотентность saga.
--
-- 1) version — optimistic locking на строке заказа. Два конкурентных
--    изменения одного заказа (редоставление события, обработанное на двух
--    экземплярах order-service) не «перетирают» друг друга:
--    UPDATE orders SET ... , version = version + 1 WHERE id = ? AND version = N
--    у проигравшего гонки меняет 0 строк -> OptimisticLockException ->
--    откат транзакции -> redelivery события -> дубликат по маркеру eventId
--    (processed_saga_events / processed_payment_events) -> no-op.
--
-- 2) CHECK по status: в таблицу физически нельзя записать статус вне
--    доменной модели (OrderStatus). Защита «на уровне БД», а не только
--    в коде — некорректный write из любого источника (даже SQL-скриптом
--    руками) упадёт с ошибкой, а не тихо испортит состояние saga.
ALTER TABLE orders ADD COLUMN version BIGINT NOT NULL DEFAULT 0;

ALTER TABLE orders ADD CONSTRAINT orders_status_check
    CHECK (status IN ('CREATED', 'PAID', 'CANCELLING', 'CANCELLED', 'CONFIRMED', 'FAILED'));
