-- Этап 8 (saga): реальный «склад» — товары с остатками, и резервы становятся
-- конкретными (какой товар, в каком количестве).

-- 1) Товары на складе. available — можно забронировать сейчас;
--    reserved — уже обещано заказам. version — optimistic locking
--    (параллельные резервы одного товара не «перерасходуют» остаток).
CREATE TABLE inventory_items (
    product_id        VARCHAR(64) PRIMARY KEY,
    available_quantity INTEGER NOT NULL CHECK (available_quantity >= 0),
    reserved_quantity  INTEGER NOT NULL DEFAULT 0 CHECK (reserved_quantity >= 0),
    version           BIGINT  NOT NULL DEFAULT 0,
    created_at        TIMESTAMPTZ NOT NULL,
    updated_at        TIMESTAMPTZ NOT NULL
);

-- Демо-товары: по ним работают E2E-тесты и ручная проверка (curl).
INSERT INTO inventory_items (product_id, available_quantity, reserved_quantity, version, created_at, updated_at)
VALUES ('product-1', 100, 0, 0, now(), now()),
       ('product-2', 50, 0, 0, now(), now());

-- 2) Резервы: теперь — конкретные (товар + количество).
ALTER TABLE reservations ADD COLUMN product_id VARCHAR(64);
ALTER TABLE reservations ADD COLUMN quantity   INTEGER NOT NULL DEFAULT 1;

-- 3) Статусы резерва: с этапа 8 появляется RELEASED (снятие резерва).
ALTER TABLE reservations DROP CONSTRAINT reservations_status_check;
ALTER TABLE reservations ADD CONSTRAINT reservations_status_check
    CHECK (status IN ('RESERVED', 'RELEASED', 'FAILED'));
