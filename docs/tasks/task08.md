# Задача 08: Publisher Confirms

> Блок: **База (выпуск после 14)** | Тег: `task08` | Тест: `Task08Test` | Docker: да (RabbitMQ, Postgres)

## Цель

Производитель УЗНАЁТ, что broker получил сообщение (publisher confirms). Брокер мёртв/не подтвердил -> исключение -> REST 500, но заказ в БД («тихой» потери события нет: клиент увидит ошибку и сможет повторить).

## Теория (5–10 минут)

- Без confirms: publish() == «отправил в socket». Broker мог не получить (падение, переполнение) — producer об этом не знает. Тихая потеря события.
- Publisher confirms: broker ack'ит каждое (или пачку) сообщение(ий) с seqNo. publish -> confirmSelect -> publish -> waitForConfirms(timeout). nack/timeout -> EventPublishException.
- Классический конфликт: БД и брокер — две системы. «Сначала БД, потом publish с confirms» — лучший вариант из простых: потеря возможна, НО видна (500). Полное решение — outbox (задача 17).
- batch confirms — производительнее (один ack на пачку); single — проще.

## ТЗ (что нужно сделать)

- ConfirmingPublisher: confirmSelect + getNextPublishSeqNo + waitForConfirms; nack/timeout -> EventPublishException.
- order: publish OrderCreated через ConfirmingPublisher; GlobalExceptionHandler: EventPublishException -> 500.

## Тест (что проверяет)

- Брокер жив: 201 + сообщение в очереди.
- Брокер остановлен (или публикация в exchange без bindings): подтверждения нет -> 500, заказ в БД со статусом CREATED (бизнес-транзакция не откатилась).

## Как работает тест

Остановка контейнера RabbitMQ (TestRabbitBroker.stop/start) или публикация в непривязанный exchange. REST-код + SQL-проверка заказа.

## Подсказки (спойлер)

<details>
<summary>раскрыть</summary>

- waitForConfirms имеет TIMEOUT — брокер «жив, но молчит» == broker мёртв.
- 500 на POST /api/orders — ОСОЗНАННЫЙ ответ: «заказ создался, событие нет — повтори». Клиент с идемпотентным POST (idempotency key) повторит безопасно.

</details>

## Эталонное решение (сниппеты из reference/v1.0)

Полный просмотр файла эталона (ветка `main` / тег `reference/v1.0` — эталон, не изменять):

```bash
git show reference/v1.0:common/src/main/java/com/example/mq/common/publishing/ConfirmingPublisher.java
git show reference/v1.0:order-service/src/main/java/com/example/mq/order/api/GlobalExceptionHandler.java
```

Ключевые места:

- `common/src/main/java/com/example/mq/common/publishing/ConfirmingPublisher.java` — `waitForConfirms`
- `order-service/src/main/java/com/example/mq/order/api/GlobalExceptionHandler.java` — `EventPublishException`

## Самопроверка

- Логи order-service: EventPublishException с seqNo.
- psql: заказ есть, статус CREATED.
- RabbitMQ UI: очередь пуста (сообщение не дошло).

## Подшаг «Ваш тест»

Добавь ассерт: после 500 заказ в БД И очередь пуста (событие не «зависло» нигде).
