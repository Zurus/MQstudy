# Задача 33: Load (N ордеров -> lag=0, drain)

> Блок: **Брокеры и экосистема** | Тег: `task33` | Тест: `Task33Test` | Docker: да (Kafka, Postgres)

## Цель

Нагрузочные сценарии (load-lab): N=1000 заказов (3 партиции, 3 consumer'а, медленный gateway) -> lost=0, dups=0, endLag=0, пик backlog'а > total/2 поглощён (drain до 0); сбой перед коммитом батча -> redelivery без дублей; каждый member группы съел ~1/3 партиций.

## Теория (5–10 минут)

- Load = «поток быстрее, чем обработчик» (backpressure, 27) + «много» (1000/10000). Брокер — «амортизатор» (не место потери): backlog копится у брокера, consumer «догоняет».
- 6 сценариев (LoadScenarios): baseline1000 (3 партиции/3 consumer, lag~0), load10000SlowConsumer (backlog -> drain), multipleConsumersShareLoad (3 члена = 3 партиции, каждый 1/3), redeliveryNoDuplicates (crash -> повтор, но effects уникальны), rateLimitedGateway (лимитер), circuitBreakerProtectsGateway (breaker).
- Mасштабирование consumption = ЧЛЕНОВ ГРУППЫ (не потоков в одном процессе). Каждая партиция — ОДНОМУ члену.
- Crash перед commit'ом батча -> батч (max.poll.records) redelivered; идемпотентность (eventId) = дублей-эффектов НЕТ (rawDeliveries > N, uniqueEffects == N).

## ТЗ (что нужно сделать)

- LoadRunner: producer acks=all, N consumer'ов, crash, offsets.
- LoadScenarios: 6 сценариев (свежий топик/группа на каждый, UUID-имена).
- GatewaySimulator: slowdown + fail ratio.
- scripts/load-test.sh — инфраструктура (ручной запуск).

## Тест (что проверяет)

- N=1000 (3 партиции, 3 consumer'а, медленный gateway): lost=0, dups=0, endLag=0, пик backlog'а > total/2 поглощён (drain до 0).
- Сбой перед коммитом батча -> redelivery без дублей (уникальных эффектов == N).
- Каждый member группы съел ~1/3 партиций (multipleConsumersShareLoad).

## Как работает тест

load-lab (test): LoadLabIntegrationTest (6 сценариев), payment (test): LoadIntegrationTest (1000 заказов через живые сервисы).

## Подсказки (спойлер)

<details>
<summary>раскрыть</summary>

- «Пик backlog'а > total/2» — замерять в цикле (как lag в 27), брать MAX.
- 10000 заказов — НЕ «10000 за один poll»: батчи (max.poll.records) + concurrency. Нагрузка = «поставить поток».
- endLag=0 — «догнал». НЕ «было 0 всё время» (backlog копился!).

</details>

## Эталонное решение (сниппеты из reference/v1.0)

Полный просмотр файла эталона (ветка `main` / тег `reference/v1.0` — эталон, не изменять):

```bash
git show reference/v1.0:load-lab/src/main/java/com/example/mq/loadlab/lab/LoadScenarios.java
git show reference/v1.0:load-lab/src/main/java/com/example/mq/loadlab/lab/LoadRunner.java
git show reference/v1.0:load-lab/src/test/java/com/example/mq/loadlab/lab/LoadLabIntegrationTest.java
```

Ключевые места:

- `load-lab/src/main/java/com/example/mq/loadlab/lab/LoadScenarios.java` — `class LoadScenarios`
- `load-lab/src/main/java/com/example/mq/loadlab/lab/LoadRunner.java` — `class LoadRunner`
- `load-lab/src/test/java/com/example/mq/loadlab/lab/LoadLabIntegrationTest.java` — `class LoadLabIntegrationTest`

## Самопроверка

- Логи лабы: peakLag/endLag/lost/dups по сценарию.
- psql: count(orders) == 1000, count(payments) == 1000.

## Подшаг «Ваш тест»

Добавь ассерт: multipleConsumersShareLoad — каждый из 3 consumer'ов обработал ~333 (1/3).
