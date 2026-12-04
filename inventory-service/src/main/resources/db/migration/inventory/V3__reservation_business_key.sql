-- Этап 8B: бизнес-ключ идемпотентности резерва — (order_id, product_id).
--
-- id = orderId (PK, этап 4) уже гарантирует «один заказ — одна запись».
-- Этап 8B делает бизнес-ключ ЯВНЫМ:
--   * отдельный столбец order_id (значение = id, для обратной
--     совместимости id остаётся PK; существующие строки и код не ломаются);
--   * уникальный индекс по паре (order_id, product_id): даже если логику
--     когда-нибудь изменят на «несколько записей на заказ» (например,
--     частичные резервы), второго резерва ОДНОГО И ТОГО ЖЕ товара на один
--     заказ БД не даст создать. NULL в product_id (legacy-строки до
--     этапа 8) в unique-индексе PostgreSQL считаются различимыми —
--     старые строки не конфликтуют.
ALTER TABLE reservations ADD COLUMN order_id UUID;

UPDATE reservations SET order_id = id;

ALTER TABLE reservations ALTER COLUMN order_id SET NOT NULL;

CREATE UNIQUE INDEX ux_reservations_order_product ON reservations (order_id, product_id);
