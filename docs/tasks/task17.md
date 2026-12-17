# Задача 17: Transactional outbox

> Блок: **Надёжность и согласованность** | Тег: `task17` | Тест: `Task17Test` | Docker: да (Kafka, 2× Postgres)

## Цель

Убрать «тихую потерю события» (БД закоммитилось, publish не прошёл): событие пишется в таблицу outbox в ТОЙ ЖЕ транзакции, что и бизнес-состояние; relay публикует из outbox в Kafka (PENDING -> PROCESSED/FAILED, retry+backoff).

## Теория (5–10 минут)

- Две системы (БД + брокер) = 2PC не работает (брокер не поддерживает транзакции). Outbox: «событие» — это ДАННЫЕ в нашей БД. Коммит БД = «заказ + событие» атомарно.
- Relay: опрос outbox (PENDING) -> publish в Kafka (acks=all) -> UPDATE PROCESSED (в одной транзакции с проверкой). Ошибка -> retry с backoff -> FAILED (операторский replay, задача 28).
- Свойства: событие НЕ потеряется (оно в БД); дубли ВВОЗМОЖНЫ (relay переиздаёт, consumer идемпотентен — 15/16); порядок per-key — через key.
- Trade-off: задержка (опрос) и «лишняя» таблица. Альтернатива — change-data-capture (Debezium) — не предмет курса.

## ТЗ (что нужно сделать)

- OutboxOrderEventPublisher: save OutboxEntry (PENDING) в бизнес-транзакции.
- OutboxRelay: @Scheduled poll PENDING -> KafkaTemplate.send (ack) -> PROCESSED (processed_at, retry_count) / FAILED (backoff, max-retries).

## Тест (что проверяет)

- Fault AFTER_ORDER_SAVE -> НИ заказа, НИ outbox-строки (откат транзакции).
- Норма: заказ + outbox PENDING -> relay: событие в orders.events, PROCESSED, ровно 1 OrderCreated в теме.

## Как работает тест

OutboxFaultSimulator (fault points) + SQL по outbox + KafkaOps.hasEvent.

## Подсказки (спойлер)

<details>
<summary>раскрыть</summary>

- «События в теме без outbox-строки нет» — проверка обратной стороны: relay не публикует «из воздуха».
- relay должен быть идемпотентен: PROCESSED-записи НЕ переиздаёт.

</details>

## Эталонное решение (сниппеты из reference/v1.0)

Полный просмотр файла эталона (ветка `main` / тег `reference/v1.0` — эталон, не изменять):

```bash
git show reference/v1.0:order-service/src/main/java/com/example/mq/order/outbox/OutboxOrderEventPublisher.java
git show reference/v1.0:order-service/src/main/java/com/example/mq/order/outbox/OutboxRelay.java
```

Ключевые места:

- `order-service/src/main/java/com/example/mq/order/outbox/OutboxOrderEventPublisher.java` — `class OutboxOrderEventPublisher`
- `order-service/src/main/java/com/example/mq/order/outbox/OutboxRelay.java` — `class OutboxRelay`

## Самопроверка

- psql: SELECT id, status, retry_count, processed_at FROM outbox.
- kafka-console-consumer: ровно 1 OrderCreated по заказу.

## Подшаг «Ваш тест»

Добавь ассерт: outbox.retry_count == 0 при нормальной публикации (с первого раза).
