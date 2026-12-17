# Задача 36: Kafka Streams: агрегация (stateful)

> Блок: **Брокеры и экосистема** | Тег: `task36` | Тест: `Task36Test` | Docker: да (Kafka)

## Цель

Stateful-обработка (analytics-service): source -> parse -> KTable (watermark) -> join -> reduce/aggregate -> product.stats/paid.total. RocksDB state stores + changelog-топики (KIP-217). Replay (offsets->0, stateDir удалён, рестарт) -> те же значения (без двойного счёта).

## Теория (5–10 минут)

- Kafka Streams — «stateful-обработка в потоке»: не «опрос БД», а «подписка на поток + состояние». Topology: source -> parse -> KTable (key=product) -> reduce/aggregate -> sink.
- State stores: RocksDB (локально, per-partition). Changelog-топики (KIP-217): «копия» state в Kafka (recovery: если store «потерян» — rebuild из changelog).
- Watermark: «все события с eventTime <= W уже пришли» (retained: late — в late-топик, 37). Per-key (product) — «не глобальный».
- EOS (v2): state + output — в одной Kafka-транзакции. Crash -> state «откатится» (replay), output — без дублей.
- Replay: offsets -> 0 + stateDir удалён = «с нуля». Changelog-топики — «страховка» (rebuild state). Итог: те же значения (идемпотентность агрегата).

## ТЗ (что нужно сделать)

- AnalyticsTopology: KStream -> parse (JsonSerde) -> KTable (watermark) -> join -> reduce/aggregate -> product.stats/paid.total.
- StreamsManager: start/stop/replay, stateDir.
- EnvelopeTimestampExtractor: event-time (occurredAt из конверта).
- JsonSerde: JSON -> EventView.
- AnalyticsController: /topology, /state, /replay, /metrics.

## Тест (что проверяет)

- 8 событий (2 товара) -> тема analytics.product.stats: p1={2, paid 1, 100.50}, p2={2, 1, 250.00}; analytics.paid.total TOTAL=350.50.
- Queryable store (/state) совпадает.
- Replay (offsets->0, stateDir удалён, рестарт) -> те же значения (без двойного счёта).
- Changelog-топики существуют (KIP-217).

## Как работает тест

analytics-service (test): AnalyticsIntegrationTest (агрегаты, replay, восстановление). KafkaOps: чтение analytics.product.stats.

## Подсказки (спойлер)

<details>
<summary>раскрыть</summary>

- KTable — «таблица» (key -> value, меняется). KStream — «поток» (последовательность). Агрегация — KTable.
- stateDir — локально (RocksDB). Удалить = «потерять state» -> rebuild из changelog (KIP-217) ИЛИ replay с нуля (offsets->0).
- Replay — «пересчитать с нуля»: offsets->0 + stateDir удалён = «с нуля». Идемпотентность агрегата = «без двойного счёта».

</details>

## Эталонное решение (сниппеты из reference/v1.0)

Полный просмотр файла эталона (ветка `main` / тег `reference/v1.0` — эталон, не изменять):

```bash
git show reference/v1.0:analytics-service/src/main/java/com/example/mq/analytics/streams/AnalyticsTopology.java
git show reference/v1.0:analytics-service/src/main/java/com/example/mq/analytics/streams/StreamsManager.java
git show reference/v1.0:analytics-service/src/main/java/com/example/mq/analytics/api/AnalyticsController.java
```

Ключевые места:

- `analytics-service/src/main/java/com/example/mq/analytics/streams/AnalyticsTopology.java` — `class AnalyticsTopology`
- `analytics-service/src/main/java/com/example/mq/analytics/streams/StreamsManager.java` — `class StreamsManager`
- `analytics-service/src/main/java/com/example/mq/analytics/api/AnalyticsController.java` — `class AnalyticsController`

## Самопроверка

- analytics.product.stats: p1/p2 (count, paid, sum).
- /state: queryable store (совпадает).
- Changelog-топики (kafka-topics --list).

## Подшаг «Ваш тест»

Добавь ассерт: после replay count(p1) == 2 (не 4 — «без двойного счёта»).
