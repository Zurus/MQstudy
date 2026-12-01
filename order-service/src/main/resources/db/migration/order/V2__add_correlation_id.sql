-- Этап 4: correlationId хранится в заказе, чтобы OrderCancelled (и другие
-- события отменения) шли с тем же сквозным id, что и OrderCreated.
ALTER TABLE orders ADD COLUMN correlation_id VARCHAR(64) NOT NULL DEFAULT '';
