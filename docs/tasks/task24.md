# Задача 24: Метрики (Prometheus)

> Блок: **Продвинутый** | Тег: `task24` | Тест: `Task24Test` | Docker: да (Kafka, 2× Postgres)

## Цель

Метрики mq.* в /actuator/prometheus: producer (messages.sent — подтверждённые), consumer (received/processed{outcome}), DLQ (events с topic/reason). Согласованы с БД.

## Теория (5–10 минут)

- Метрики = «телеметрия» микросервисов. Prometheus-формат: metric_name{labels} value. ТИПЫ: Counter (монотонный), Gauge (момент), Histogram (распределение).
- producer.messages.sent — считает ПУБЛИКУЮЩИЕ (подтверждённые) события, НЕ «пробовал отправить».
- consumer.processed{outcome=success|error|dlt} — «что с обработкой». received - processed = «в полёте/ошибка» (lag-сигнал).
- dlq.events{topic, reason} — «сколько и почему умерло». Растущий счётчик — АЛАРМ.

## ТЗ (что нужно сделать)

- ProducerMetrics/ConsumerMetrics/DlqMetrics (common/metrics): Micrometer counters в publisher'ах/pipeline.
- KafkaLagSampler (26) и RecoveryMetrics (28) — дальше.

## Тест (что проверяет)

- N=5 заказов -> mq.producer.messages.sent{order-service} >= 5.
- payment: mq.consumer.messages.received / processed{outcome=success} согласованы с БД (5 COMPLETED).
- Poison -> mq.dlq.events{orders.events.dlt, INVALID_JSON} > 0 + запись в DLT.

## Как работает тест

GET /actuator/prometheus + Prom.sum (парсер тестовой инфраструктуры). Сравнение с SQL.

## Подсказки (спойлер)

<details>
<summary>раскрыть</summary>

- Метрики СЧИТываются (pull), не «отправляются». /actuator/prometheus — текст.
- Счётчик vs gauge: sent — счётчик (растёт); lag — gauge (может падать).

</details>

## Эталонное решение (сниппеты из reference/v1.0)

Полный просмотр файла эталона (ветка `main` / тег `reference/v1.0` — эталон, не изменять):

```bash
git show reference/v1.0:common/src/main/java/com/example/mq/common/metrics/ProducerMetrics.java
git show reference/v1.0:common/src/main/java/com/example/mq/common/metrics/ConsumerMetrics.java
```

Ключевые места:

- `common/src/main/java/com/example/mq/common/metrics/ProducerMetrics.java` — `class ProducerMetrics`
- `common/src/main/java/com/example/mq/common/metrics/ConsumerMetrics.java` — `class ConsumerMetrics`

## Самопроверка

- curl /actuator/prometheus | grep mq_ — все счётчики.
- Сравнить с psql count(payments).

## Подшаг «Ваш тест»

Добавь ассерт: mq_consumer_messages_received - processed{success} == 0 после догона.
