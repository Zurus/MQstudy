# Задача 27: Backpressure

> Блок: **Продвинутый** | Тег: `task27` | Тест: `Task27Test` | Docker: да (Kafka, 2× Postgres)

## Цель

Медленный consumer под всплеском: backlog накопился (пиковый lag > 0) и рассосался (lag=0), без потерь (все N), per-key ordering сохранён.

## Теория (5–10 минут)

- Backpressure = «поток быстрее, чем обработчик». В Kafka — это ЛАГ: сообщения копятся в broker'е (не в процессе!), consumer «догоняет» в своём темпе.
- Настройка consumer'а: concurrency (потоков) + max-poll-records (батч) — «пропускная способность» обработчика. Медленный обработчик + большой батч = lag.
- Потери ИСКЛЮЧЕНЫ (at-least-once, 13): backlog — не потери. Идемпотентность (15/16) — страховка от дублей при redelivery.
- Защита ОТ backpressure (rate limit/circuit breaker, 32) и ОТ «зависшего» consumer'а (max.poll.interval, task) — отдельный пласт.

## ТЗ (что нужно сделать)

- PaymentSimulator.slowDown(N) — медленный «gateway» (обработка N мс).
- Vсплеск: N OrderCreated за короткий промежуток.
- Метрики: пиковый lag, после догона lag=0.

## Тест (что проверяет)

- slowDown + всплеск 30 -> пиковый lag >= 1; после догона lag <= 0; 30/30 COMPLETED, без потерь.
- per-key ordering: OrderCreated -> OrderCancelled (один orderId) -> платёж COMPLETED -> REFUNDED; ровно 1 платёж; ровно 1 PaymentRefunded.

## Как работает тест

PaymentSimulator (POST /internal/simulator/slowdown?ms=N). Prom.sum по mq_consumer_lag в ЦИКЛЕ (пик). KafkaOps.readAllSettled (итог).

## Подсказки (спойлер)

<details>
<summary>раскрыть</summary>

- «Пик lag'а» — замерять в цикле (каждые 100-200мс) и брать MAX: один запрос «не вовремя» = 0.
- Порядок per-key (11): created/cancelled одного orderId — в одной партиции, потому и порядок.

</details>

## Эталонное решение (сниппеты из reference/v1.0)

Полный просмотр файла эталона (ветка `main` / тег `reference/v1.0` — эталон, не изменять):

```bash
git show reference/v1.0:payment-service/src/main/java/com/example/mq/payment/simulator/PaymentSimulator.java
```

Ключевые места:

- `payment-service/src/main/java/com/example/mq/payment/simulator/PaymentSimulator.java` — `slowDown`

## Самопроверка

- Grafana: график mq_consumer_lag во время всплеска (горб и спад).
- psql: 30 COMPLETED.

## Подшаг «Ваш тест»

Добавь ассерт: средний e2e.latency (25) во время всплеска > baseline.
