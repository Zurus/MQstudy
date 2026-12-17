# Задача 37: Kafka Streams: окна (tumbling) + late

> Блок: **Брокеры и экосистема** | Тег: `task37` | Тест: `Task37Test` | Docker: да (Kafka)

## Цель

Оконная агрегация: tumbling 60s, grace 5s -> analytics.order.windows. Late-проверка: событие со старым event-time (после watermark+grace) -> analytics.late (оригинальный JSON, key=orderId) и НЕ в агрегатах. Метрика late.total.

## Теория (5–10 минут)

- Tumbling window: «неперекрывающиеся» окна (60s: [0,60), [60,120), ...). Каждое событие — в ОДНОМ окне (по eventTime).
- Grace: «сколько можно опоздать» (5s). Watermark W = «max(eventTime) - retention». Событие с eventTime < W - grace = LATE (не в окне, в late-топик).
- Late-топик (analytics.late): «опоздавшие» события (оригинальный JSON, key=orderId). НЕ в агрегатах (count не изменился).
- Метрика late.total: «сколько опоздало» (растущий счётчик).
- Почему окна: «агрегировать по времени» (1 мин -> count/sum). НЕ «по key» (36 — по key).

## ТЗ (что нужно сделать)

- AnalyticsTopology: оконная часть (tumbling 60s, grace 5s -> analytics.order.windows).
- LateCheck: watermark per product + grace (решение 37).
- OrderWindowStat: {productId, start, end, orderCount}.
- Тема analytics.late.

## Тест (что проверяет)

- Событие со старым event-time (после watermark+grace) -> analytics.late (оригинальный JSON, key=orderId) и НЕ в агрегатах (count не изменился).
- События внутри 60s-окна -> OrderWindowStat{productId, start, end, orderCount}.
- Метрика late.total = 1.
- Окно закрывается новым событием (queryable store).

## Как работает тест

analytics-service (test): AnalyticsIntegrationTest (lateEventsGotoLateTopic), streams/LateCheckTest (unit).

## Подсказки (спойлер)

<details>
<summary>раскрыть</summary>

- Watermark — НЕ «real-time» (текущее время), а «event-time» (max eventTime). «Опоздало» = «eventTime < watermark - grace».
- Late — НЕ «потеря»: событие в analytics.late (материал для разбора/повтора).
- Окно «закрывается» новым событием (в следующем окне) — НЕ «таймером» (tumbling: нет «фиксированного закрытия»).

</details>

## Эталонное решение (сниппеты из reference/v1.0)

Полный просмотр файла эталона (ветка `main` / тег `reference/v1.0` — эталон, не изменять):

```bash
git show reference/v1.0:analytics-service/src/main/java/com/example/mq/analytics/streams/AnalyticsTopology.java
git show reference/v1.0:analytics-service/src/main/java/com/example/mq/analytics/streams/LateCheck.java
git show reference/v1.0:analytics-service/src/main/java/com/example/mq/analytics/streams/OrderWindowStat.java
```

Ключевые места:

- `analytics-service/src/main/java/com/example/mq/analytics/streams/AnalyticsTopology.java` — `windowedBy`
- `analytics-service/src/main/java/com/example/mq/analytics/streams/LateCheck.java` — `class LateCheck`
- `analytics-service/src/main/java/com/example/mq/analytics/streams/OrderWindowStat.java` — `class OrderWindowStat`

## Самопроверка

- analytics.order.windows: OrderWindowStat (start/end/count).
- analytics.late: опоздавшее (JSON, key=orderId).
- /metrics: late.total == 1.

## Подшаг «Ваш тест»

Добавь ассерт: analytics.late — ровно 1 событие (late.total == 1).
