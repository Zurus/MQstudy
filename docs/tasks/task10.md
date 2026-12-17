# Задача 10: Первое сообщение (Kafka)

> Блок: **База (выпуск после 14)** | Тег: `task10` | Тест: `Task10Test` | Docker: да (Kafka, 2× Postgres)

## Цель

Первая запись в Kafka: создание заказа -> OrderCreated в теме orders.events (key=orderId, заголовок x-event-type), payment-service читает через @KafkaListener. Сравнить ментальную модель с RabbitMQ (лог vs очередь).

## Теория (5–10 минут)

- Kafka — LOG (журнал): append-only последовательность записей с offset'ами, разбитая на PARTITIONS. Сообщение НЕ «съедается»: каждый consumer (группа) читает со СВОЕГО offset'а.
- key -> партиция (partitioner: hash(key) % N). Записи с одним key — в одной партиции -> порядок per-key.
- acks=all: producer получает ack, когда запись записана во ВСЕ ISR-реплики. Без acks (0/1) — риск потери при падении.
- В отличие от очереди: consumer может «перечитать» (перевести offset назад), может быть несколько НЕЗАВИСИМЫХ потребителей одного потока (разные группы).

## ТЗ (что нужно сделать)

- order-service: KafkaOrderEventPublisher (KafkaTemplate, acks=all, key=orderId, заголовок x-event-type=OrderCreated) + бёны KafkaConfig (template, factory, admin).
- payment-service: @KafkaListener на orders.events -> платёж COMPLETED.

## Тест (что проверяет)

- POST /api/orders -> в теме orders.events запись: key=orderId, заголовок x-event-type=OrderCreated (чтение «голым» Kafka-consumer'ом),
- Платёж COMPLETED (SQL).

## Как работает тест

Testcontainers Kafka (KRaft, apache/kafka:3.7.0) + 2 PG. «Голый» consumer — KafkaOps.consumer/awaitRecord (задачи 10-29 строятся на нём).

## Подсказки (спойлер)

<details>
<summary>раскрыть</summary>

- Key — orderId (String), не eventId: порядок важен PER ORDER.
- Заголовок x-event-type — «тип события», т.к. в одной теме разные события (OrderCreated/OrderCancelled/OrderConfirmed). Без него consumer не знает, что делать с записью.

</details>

## Эталонное решение (сниппеты из reference/v1.0)

Полный просмотр файла эталона (ветка `main` / тег `reference/v1.0` — эталон, не изменять):

```bash
git show reference/v1.0:order-service/src/main/java/com/example/mq/order/events/KafkaOrderEventPublisher.java
git show reference/v1.0:order-service/src/main/java/com/example/mq/order/events/KafkaConfig.java
```

Ключевые места:

- `order-service/src/main/java/com/example/mq/order/events/KafkaOrderEventPublisher.java` — `class KafkaOrderEventPublisher`
- `order-service/src/main/java/com/example/mq/order/events/KafkaConfig.java` — `kafkaTemplate`

## Самопроверка

- `kafka-console-consumer --bootstrap-server ... --topic orders.events --property print.key=true --from-beginning`.
- `kafka-describe --topic orders.events` (партиции, ISR).
- psql: payments.status = COMPLETED.

## Подшаг «Ваш тест»

Добавь ассерт: заголовок x-event-type == "OrderCreated" в записи темы.
