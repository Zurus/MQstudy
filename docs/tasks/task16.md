# Задача 16: Business-идемпотентность (UNIQUE в БД)

> Блок: **Надёжность и согласованность** | Тег: `task16` | Тест: `Task16Test` | Docker: да (Kafka, 2–3× Postgres)

## Цель

Второй уровень защиты: событие с НОВЫМ eventId, но на тот же order_id (или order+product) -> UNIQUE-ограничение БД = 1 платёж / 1 резерв, побочных эффектов нет.

## Теория (5–10 минут)

- Маркер eventId защищает от дубля ДОСТАВКИ. Но событие может прийти «по делу» дважды: producer переиздаёт (retry), событие «новое» (новый eventId), а бизнес-факт тот же (заказ уже оплачен).
- Бизнес-инварианты = UNIQUE-ограничения: payments.order_id UNIQUE (одна оплата на заказ), reservations(order_id, product_id) UNIQUE (один резерв на товар в заказе).
- DataIntegrityViolationException -> «уже существует» -> no-op (НЕ ошибка). Это НОРМАЛЬНЫЙ исход, а не сбой.
- Три уровня: consumer (маркер eventId) / business (уникальность домена) / DB-unique (арбитр гонки). Каждый ловит, что предыдущий не видит.

## ТЗ (что нужно сделать)

- payment: catch DataIntegrityViolationException -> no-op (платёж не дублируется).
- inventory: unique(order_id, product_id) на резерв; unique violation -> no-op.

## Тест (что проверяет)

- Новый eventId на тот же order_id -> 1 платёж (unique), 1 строка, побочных эффектов нет.
- Новый eventId на тот же order+product -> ровно 1 резерв.

## Как работает тест

Producer'ом публикуем «новое» событие (свежий eventId) на уже оплаченный заказ; SQL: count(payments) / count(reservations) == 1.

## Подсказки (спойлер)

<details>
<summary>раскрыть</summary>

- UNIQUE — это НЕ «ошибка БД, которую надо чинить»: это ЗАЩИТА. Логи — WARN «дубль по business-key, no-op».
- Ключ уникальности — доменный (order_id), НЕ eventId: eventId «новый», бизнес-факт — тот же.

</details>

## Эталонное решение (сниппеты из reference/v1.0)

Полный просмотр файла эталона (ветка `main` / тег `reference/v1.0` — эталон, не изменять):

```bash
git show reference/v1.0:payment-service/src/main/resources/db/migration/payment/V1__init.sql
git show reference/v1.0:inventory-service/src/main/java/com/example/mq/inventory/service/InventoryService.java
```

Ключевые места:

- `payment-service/src/main/resources/db/migration/payment/V1__init.sql` — `payments ... order_id UNIQUE`
- `inventory-service/src/main/java/com/example/mq/inventory/service/InventoryService.java` — `DataIntegrityViolationException`

## Самопроверка

- psql: SELECT count(*) FROM payments WHERE order_id=... — 1 после «повторного» события.
- Логи: «business duplicate, no-op».

## Подшаг «Ваш тест»

Добавь ассерт: после business-дубля в payments.events НЕТ нового PaymentCompleted.
