# Задача 13: Offsets и manual commit

> Блок: **База (выпуск после 14)** | Тег: `task13` | Тест: `Task13Test` | Docker: да (Kafka, 2× Postgres)

## Цель

Manual commit offsets: ack ТОЛЬКО после обработки. Crash/остановка ДО commit'а -> redelivery с последнего закоммиченного offset. Потерь нет, дубли возможны (at-least-once) — идемпотентность (15) сделает из дублей no-op.

## Теория (5–10 минут)

- Offset — «курсор» consumer'а в партиции. auto-commit: broker сам двигает (еже-N-мс) — окно потери: обработал, но commit не ушёл (crash).
- Manual commit (AckMode.MANUAL): commit после commit'а бизнес-транзакции. Crash между ними = редоставка того же сообщения (at-least-once).
- at-least-once + идемпотентная обработка = «эффективно once» — фундаментальная пара Kafka (повторно в задаче 31).
- Replay: offsets можно ПЕРЕМОТТЬ назад (kafka-consumer-groups --reset-offsets / KIP-106 alterConsumerGroupOffsets) — «перечитать историю» (задачи 28/36).

## ТЗ (что нужно сделать)

- payment listener: AckMode.MANUAL (Acknowledgment в сигнатуре), ack() ПОСЛЕ commit'а БД.
- ConsumerFaultSimulator: fault point «до ack» (остановить listener до commit'а).

## Тест (что проверяет)

- Сбой ДО ack (fault point / остановка listener'а) -> рестарт consumer'а -> запись redelivered с последнего закоммиченного offset (redelivery видна).
- Потерь нет; Admin listConsumerGroupOffsets — корректные offsets.

## Как работает тест

ConsumerFaultSimulator (fault points) или stop()/start() listener-контейнера. Redelivery видна: дубль eventId в теме payments.events И/ИЛИ x-dl-заголовки.

## Подсказки (спойлер)

<details>
<summary>раскрыть</summary>

- Commit в КАЖДОЙ партиции независимо: батч из 3 партиций = 3 commit'а. Ack — per-record.
- «Потеря» при auto-commit: обработал (платёж создан), commit не ушёл, crash, rebalance -> другой consumer берёт от ПОСЛЕДНЕГО commit'а -> дубль. Идемпотентность (15) — страховка.

</details>

## Эталонное решение (сниппеты из reference/v1.0)

Полный просмотр файла эталона (ветка `main` / тег `reference/v1.0` — эталон, не изменять):

```bash
git show reference/v1.0:payment-service/src/main/java/com/example/mq/payment/events/KafkaOrdersEventsListener.java
git show reference/v1.0:payment-service/src/main/java/com/example/mq/payment/simulator/ConsumerFaultSimulator.java
```

Ключевые места:

- `payment-service/src/main/java/com/example/mq/payment/events/KafkaOrdersEventsListener.java` — `AcknowledgeMode`
- `payment-service/src/main/java/com/example/mq/payment/simulator/ConsumerFaultSimulator.java` — `FaultPoint`

## Самопроверка

- `kafka-consumer-groups --describe --group payments-group` — CURRENT-OFFSET vs LAG.
- Логи: dublicate eventId (redelivery) — платёж создан 1 раз.

## Подшаг «Ваш тест»

Добавь ассерт: после redelivery платёж создан ровно 1 раз (пока «везёт» — без идемпотентности, 15).
