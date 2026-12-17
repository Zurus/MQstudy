# Задача 25: Observability (E2E-latency + process.time)

> Блок: **Продвинутый** | Тег: `task25` | Тест: `Task25Test` | Docker: да (Kafka, 2× Postgres); Prometheus/Grafana — ручная (compose observability)

## Цель

Задержки в метриках: e2e.latency (от occurredAt события до обработки) и process.time (время бизнес-обработки). + correlationId (23) = «видим» цепочку.

## Теория (5–10 минут)

- e2e.latency = now - occurredAt: «как долго событие шло» (publisher -> broker -> consumer). Раздувается при lag/backpressure.
- process.time = время бизнес-обработчика: «медленный» consumer находит тут (а не в e2e).
- Вместе: e2e велико + process мало = «стояло в очереди»; e2e велико + process велико = «медленный обработчик».
- Prometheus/Grafana — «витрина»: scrape /actuator/prometheus, дашборды.

## ТЗ (что нужно сделать)

- ConsumerMetrics: timer'ы e2e.latency (от occurredAt в конверте) и process.time (вокруг handler'а) в KafkaConsumerPipeline.

## Тест (что проверяет)

- E2E: X-Correlation-Id в ответе + [cid] в логах (23).
- mq.consumer.e2e.latency_seconds_count/sum >= 1, средний < 60с; mq.consumer.process_time_seconds_count >= 1.

## Как работает тест

Тот же сценарий, что 24/23, + чтение timer-метрик (Prom.sum по _count/_sum).

## Подсказки (спойлер)

<details>
<summary>раскрыть</summary>

- Timer в Micrometer = 3 метрики: _sum, _count, _max (+percentile histogram). Среднее = _sum/_count.
- occurredAt — из КОНВЕРТА (producer'а), не из Kafka (timestamp записи): «от факта до обработки», не «от записи до обработки».

</details>

## Эталонное решение (сниппеты из reference/v1.0)

Полный просмотр файла эталона (ветка `main` / тег `reference/v1.0` — эталон, не изменять):

```bash
git show reference/v1.0:common/src/main/java/com/example/mq/common/metrics/ConsumerMetrics.java
git show reference/v1.0:infra/observability/prometheus.yml
```

Ключевые места:

- `common/src/main/java/com/example/mq/common/metrics/ConsumerMetrics.java` — `e2e`
- `infra/observability/prometheus.yml` — `scrape_configs`

## Самопроверка

- Grafana (compose --profile observability): дашборды mq_*.
- curl /actuator/prometheus | grep e2e.

## Подшаг «Ваш тест»

Добавь ассерт: после медленного gateway (27) e2e.latency вырастает (среднее > baseline).
