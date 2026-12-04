-- Этап 8B: конкурентная обработка и идемпотентность saga.
--
-- 1) version — optimistic locking на строке платежа. Гонка двух
--    OrderCancelled (редоставление на двух экземплярах) за перевод
--    COMPLETED -> REFUNDED: проигравший получает OptimisticLockException
--    -> откат -> redelivery -> dубликат по маркеру eventId -> no-op.
--    Деньги возвращаются ровно один раз.
--
-- 2) CHECK по status: статус вне PaymentStatus (PENDING/COMPLETED/FAILED/
--    REFUNDED) в таблицу не записать.
--
-- 3) Бизнес-ключ идемпотентности — payments.order_id UNIQUE — уже
--    существует с этапа 1 (V1__init.sql) и с этапа 6 проверяется
--    интеграционными тестами: второй Payment на один order_id (даже для
--    события с НОВЫМ eventId) БД не даст создать. Повторяем здесь,
--    чтобы весь набор «ограничений этапа 8B» был виден в одном месте.
ALTER TABLE payments ADD COLUMN version BIGINT NOT NULL DEFAULT 0;

ALTER TABLE payments ADD CONSTRAINT payments_status_check
    CHECK (status IN ('PENDING', 'COMPLETED', 'FAILED', 'REFUNDED'));
