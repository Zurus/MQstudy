# Задача 03: Платёжный поток (полный Rabbit E2E)

> Блок: **База (выпуск после 14)** | Тег: `task03` | Тест: `Task03Test` | Docker: да (RabbitMQ, 4× Postgres)

## Цель

Полная цепочка на RabbitMQ: POST /api/orders -> платёж COMPLETED -> заказ PAID -> резерв инвентаря RESERVED -> уведомление -> копия ВСЕХ событий в аудит (fanout). Пять сервисов работают через один broker.

## Теория (5–10 минут)

- Choreography: сервисы не знают друг о друге напрямую — общаются событиями. Порядок действий выстроен тем, ЧТО каждое событие означает.
- Одна очередь может читать несколько сервисов (fanout); один exchange может питать несколько очередей (topic) — «разветвление» событий.
- audit-service — классический приём: fanout-копия всех доменных событий в одну таблицу (аудит/отладка без нагрузки на главные потребители).

## ТЗ (что нужно сделать)

- payment: OrderCreated -> платёж + событие PaymentCompleted (topic-обмен).
- order: PaymentCompleted -> CREATED->PAID + событие OrderPaid.
- inventory: OrderCreated -> резерв (RESERVED в БД) + событие InventoryReserved.
- notification: две очереди -> события OrderCreated/OrderPaid (уведомление).
- audit: fanout -> копии OrderCreated/OrderPaid/PaymentCompleted в audit_entries.

## Тест (что проверяет)

- E2E: POST /api/orders -> payment COMPLETED (SQL), order PAID (SQL), резерв RESERVED (SQL inventory).
- Уведомление записано (notification-лог/REST audit).
- В audit_entries — копии всех трёх событий (SQL: 3 строки по этому orderId).

## Как работает тест

Testcontainers: RabbitMQ + 4 Postgres-БД (orderdb/paymentdb/inventorydb/auditdb + notification). 5 Spring-приложений: 1 в JVM, остальные через ServiceApps.

## Подсказки (спойлер)

<details>
<summary>раскрыть</summary>

- Каждый сервис — только своё: читает СВОИ события, публикует СВОИ. Кто кому «должен» событие — видно в RabbitConstants.
- Если событие «потерялось» — ищи binding: обмен существует, очередь существует, а binding между ними нет.

</details>

## Эталонное решение (сниппеты из reference/v1.0)

Полный просмотр файла эталона (ветка `main` / тег `reference/v1.0` — эталон, не изменять):

```bash
git show reference/v1.0:payment-service/src/main/java/com/example/mq/payment/events/OrderCreatedListener.java
git show reference/v1.0:order-service/src/main/java/com/example/mq/order/events/PaymentCompletedListener.java
git show reference/v1.0:inventory-service/src/main/java/com/example/mq/inventory/events/OrderCreatedListener.java
```

Ключевые места:

- `payment-service/src/main/java/com/example/mq/payment/events/OrderCreatedListener.java` — `class OrderCreatedListener`
- `order-service/src/main/java/com/example/mq/order/events/PaymentCompletedListener.java` — `class PaymentCompletedListener`
- `inventory-service/src/main/java/com/example/mq/inventory/events/OrderCreatedListener.java` — `class OrderCreatedListener`

## Самопроверка

- psql в каждой БД: статусы (payments.status, orders.status, reservations.status).
- `SELECT event_type FROM audit_entries ORDER BY id` — копия всех событий.
- RabbitMQ UI: содержимое очередей (должно быть пусто после обработки).

## Подшаг «Ваш тест»

Добавь ассерт: в audit_entries ровно 3 события по orderId (OrderCreated, OrderPaid, PaymentCompleted).
