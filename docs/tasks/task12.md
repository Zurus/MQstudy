# Задача 12: Consumer groups

> Блок: **База (выпуск после 14)** | Тег: `task12` | Тест: `Task12Test` | Docker: да (Kafka, 2× Postgres)

## Цель

Consumer group: несколько consumer'ов в ОДНОЙ группе делят партиции (каждая — за одним consumer'ом), сообщение группы достаётся РОВНО ОДНОМУ из участников. Без дублей при N заказах.

## Теория (5–10 минут)

- Consumer group = «логический consumer»: broker гарантирует, что каждая партиция группы читается ОДНИМ участником. Группа масштабируется: +consumer -> +партиций к нему (rebalance).
- Rebalance: состав группы изменился (падение/приход) -> перераспределение партиций. Во время rebalance группа НЕ читает (остановка -> lag растёт).
- State группы: EMPTY -> ASSIGNING -> STABLE. describeConsumerGroups — главный инструмент диагностики (кто в группе, что назначено, offsets).
- Разные группы = независимые читатели: payments-group и audit-group читают ОДНУ тему, каждая — все сообщения (в отличие от очереди RabbitMQ).

## ТЗ (что нужно сделать)

- payment listener: groupId=payments-group (KafkaConstants).
- manual commit (AckMode.MANUAL, enable.auto.commit=false) — уже в конфиге; коммит после обработки.

## Тест (что проверяет)

- 3 заказа -> 3 платежа (группа «съела» всё, без дублей).
- Admin describeConsumerGroups: payments-group в состоянии STABLE, assignment по всем партициям, offsets закоммичены (listConsumerGroupOffsets).

## Как работает тест

AdminClient: describeConsumerGroups (state, members, assignment) + listConsumerGroupOffsets (committed offsets).

## Подсказки (спойлер)

<details>
<summary>раскрыть</summary>

- Еслиconsumer'ов БОЛЬШЕ партиций — лишние «сидят без работы» (idle): 5 consumer'ов на 3 партиции — 2 idle.
- offsets группы хранятся в broker'е (__consumer_offsets) — это и есть «память» группы.

</details>

## Эталонное решение (сниппеты из reference/v1.0)

Полный просмотр файла эталона (ветка `main` / тег `reference/v1.0` — эталон, не изменять):

```bash
git show reference/v1.0:payment-service/src/main/java/com/example/mq/payment/events/KafkaOrdersEventsListener.java
git show reference/v1.0:common/src/main/java/com/example/mq/common/KafkaConstants.java
```

Ключевые места:

- `payment-service/src/main/java/com/example/mq/payment/events/KafkaOrdersEventsListener.java` — `@KafkaListener`
- `common/src/main/java/com/example/mq/common/KafkaConstants.java` — `PAYMENTS_CONSUMER_GROUP`

## Самопроверка

- `kafka-consumer-groups --describe --group payments-group` — STATE: STABLE, ASSIGNED PARTITIONS.
- psql: count(payments) == 3 после 3 заказов.

## Подшаг «Ваш тест»

Добавь ассерт: listConsumerGroupOffsets(payments-group) — offsets >= 0 для каждой партиции (закоммичены).
