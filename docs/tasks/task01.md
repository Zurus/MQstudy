# Задача 01: Первое сообщение (RabbitMQ)

> Блок: **База (выпуск после 14)** | Тег: `task01` | Тест: `Task01Test` | Docker: да (RabbitMQ, Postgres)

## Цель

Первый асинхронный обмен: создание заказа в order-service публикует событие OrderCreated в RabbitMQ, payment-service читает его из очереди payments.order-created и создаёт платёж. order-service НЕ ждёт payment-service — только REST-ответ по заказу.

## Теория (5–10 минут)

- RabbitMQ — broker' сообщений: producer публикует в EXCHANGE, broker по BINDINGS направляет сообщения в QUEUES, consumer читает из очередей (push).
- Routing key — метка сообщения; binding (exchange, queue, routing key) решает, попадёт ли сообщение в очередь.
- Delivery mode 2 (persistent) — сообщение переживает рестарт брокера; без этого «потеря при падении» — нормальное поведение, а не баг.
- Почему асинхронно: платёж может идти 100 мс или 10 с — заказу неважно; сервисы не блокируют друг друга, нагрузку можно масштабировать независимо.

## ТЗ (что нужно сделать)

- order-service: publish OrderCreated при createOrder (RabbitOrderEventPublisher -> ConfirmingPublisher.basicPublish).
- payment-service: @RabbitListener на очереди payments.order-created -> PaymentService.createPayment (платёж COMPLETED в БД).
- Сообщение: конверт события (eventId, eventType, version, occurredAt, payload) — формат из common/EventEnvelope.

## Тест (что проверяет)

- POST /api/orders (REST — только вход) -> 201, заказ в БД со статусом CREATED (проверка SQL напрямую).
- В очереди payments.order-created появилось сообщение: читается ПРЯМЫМ AMQP-клиентом (не через REST!): тело — JSON-конверт с eventType=OrderCreated и orderId в payload.

## Как работает тест

Testcontainers: RabbitMQ + Postgres (два контейнера). order-service поднят в тестовой JVM (@SpringBootTest), payment-service — отдельный процесс (ServiceApps.start). Хелпер Amqp: connect/publish/consume/get через AMQP-клиент.

## Подсказки (спойлер)

<details>
<summary>раскрыть</summary>

- Routing key и имена очередей — в RabbitConstants (общий контракт, не выдумывать свой).
- Событие публикуется ТОЛЬКО после коммита бизнес-транзакции (сначала заказ в БД, потом publish). Пока — «вручную», outbox появится в задаче 17.
- Сообщение без deliveryMode=2 broker может потерять при рестарте — тест этого не ловит, но на проде это «исчезнувшие» события.

</details>

## Эталонное решение (сниппеты из reference/v1.0)

Полный просмотр файла эталона (ветка `main` / тег `reference/v1.0` — эталон, не изменять):

```bash
git show reference/v1.0:payment-service/src/main/java/com/example/mq/payment/events/OrderCreatedListener.java
git show reference/v1.0:order-service/src/main/java/com/example/mq/order/events/RabbitOrderEventPublisher.java
```

Ключевые места:

- `payment-service/src/main/java/com/example/mq/payment/events/OrderCreatedListener.java` — `class OrderCreatedListener`
- `order-service/src/main/java/com/example/mq/order/events/RabbitOrderEventPublisher.java` — `class RabbitOrderEventPublisher`

## Самопроверка

- `rabbitmqctl list_queues name messages` — очередь payments.order-created видна.
- `rabbitmqctl get payments.order-created '' false basic_json` — посмотреть сообщение без удаления.
- psql: `SELECT status, correlation_id FROM orders WHERE id = '...'`.

## Подшаг «Ваш тест»

Добавь ассерт: в теле сообщения (payload) orderId равен id созданного заказа.
