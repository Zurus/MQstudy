# Задача 15: Идемпотентный consumer (маркер eventId)

> Блок: **Надёжность и согласованность** | Тег: `task15` | Тест: `Task15Test` | Docker: да (Kafka, 2× Postgres)

## Цель

Доставка at-least-once -> дубли событий. Защита: маркер eventId в БД (processed_order_events / processed_payment_events) — второй раз то же событие = no-op (1 платёж, 1 OrderPaid, 1 маркер).

## Теория (5–10 минут)

- at-least-once (задача 13) гарантирует «не потеряется», НО допускает дубли. Дубль события = дубль платежа — катастрофа. Решение: idempotency key (eventId) + таблица маркеров.
- Правильный паттерн: «маркер + бизнес-операция» в ОДНОЙ транзакции БД. Исключение уникальности (маркер уже есть) = «уже обработано» -> no-op.
- Почему не «select-then-insert»: гонка (2 consumer'а одновременно) — unique-ошибка — единственный надёжный арбитр (задача 21).
- eventId — глобально уникальный (UUID), публикуется ОДИН раз producer'ом; доставляется N раз — обрабатывается 1.

## ТЗ (что нужно сделать)

- payment: processOrderCreated -> маркер ProcessedOrderEvent (таблица processed_order_events) + платёж в одной транзакции; DataIntegrityViolation -> no-op.
- order: handlePaymentCompleted -> маркер ProcessedPaymentEvent + PAID/OrderPaid.

## Тест (что проверяет)

- PaymentCompleted ×2 (тот же eventId) -> order PAID, ровно 1 OrderPaid в теме, 1 строка маркера.
- OrderCreated ×2 (тот же eventId) -> ровно 1 платёж, 1 PaymentCompleted.

## Как работает тест

«Голый» producer публикует ОДНО И ТО ЖЕ событие (тот же eventId) дважды. Проверка: SQL (count) + KafkaOps.hasEvent (ровно 1 событие в теме).

## Подсказки (спойлер)

<details>
<summary>раскрыть</summary>

- Маркер пишется ДО (или в той же транзакции, что) побочный эффект. «Сначала эффект, потом маркер» = окно дубля.
- Таблица маркеров растёт бесконечно — в проде: TTL/partitioning/архивация (не предмет задачи).

</details>

## Эталонное решение (сниппеты из reference/v1.0)

Полный просмотр файла эталона (ветка `main` / тег `reference/v1.0` — эталон, не изменять):

```bash
git show reference/v1.0:payment-service/src/main/java/com/example/mq/payment/service/PaymentService.java
git show reference/v1.0:order-service/src/main/java/com/example/mq/order/service/OrderService.java
```

Ключевые места:

- `payment-service/src/main/java/com/example/mq/payment/service/PaymentService.java` — `ProcessedOrderEvent`
- `order-service/src/main/java/com/example/mq/order/service/OrderService.java` — `ProcessedPaymentEvent`

## Самопроверка

- psql: SELECT * FROM processed_order_events WHERE order_id=... — 1 строка.
- kafka-console-consumer: 1 PaymentCompleted на 2 опубликованных OrderCreated.

## Подшаг «Ваш тест»

Добавь ассерт: после дубля в payments.events ровно 1 PaymentCompleted (hasEvent == 1).
