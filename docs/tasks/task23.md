# Задача 23: CorrelationId (сквозной трейсинг)

> Блок: **Продвинутый** | Тег: `task23` | Тест: `Task23Test` | Docker: да (Kafka, 2–4× Postgres)

## Цель

Один correlationId на всю цепочку: HTTP X-Correlation-Id -> REST-ответ -> заголовок события (x-correlation-id) -> БД (orders.correlation_id) -> логи всех сервисов ([cid] в MDC). Без клиентского заголовка — сервис генерирует UUID.

## Теория (5–10 минут)

- Корреляция — «нить» через асинхронный мир: один id связывает все события ОДНОЙ бизнес-операции (заказа) во всех сервисах и логах.
- MDC (Mapped Diagnostic Context): key=value в логах (logback pattern %X{cid}). «[cid:...]» — grep по id = полная история заказа.
- Источник: клиент (X-Correlation-Id) — если есть; иначе — генерация (UUID) в entry-точке (order-service). Дальше — только ПЕРЕДАЧА (заголовки/конверт).
- Почему не traceId (OpenTelemetry): учебный аналог — тот же принцип, проще инструментально (MDC + заголовки).

## ТЗ (что нужно сделать)

- CorrelationIdFilter (HTTP): X-Correlation-Id -> MDC + ответ (или генерация).
- CorrelationContext: propagation в Kafka-заголовок x-correlation-id.
- Order.correlationId (БД, V2).

## Тест (что проверяет)

- POST с X-Correlation-Id -> ответ с тем же id; [cid] в логах order-service; заголовок OrderCreated = тот же; PaymentCompleted = тот же; orders.correlation_id = тот же (SQL).
- Без заголовка: генерируется UUID и возвращается в ответе.

## Как работает тест

ListAppender (logback) для перехвата логов; KafkaOps.header — заголовки событий; SQL — orders.correlation_id.

## Подсказки (спойлер)

<details>
<summary>раскрыть</summary>

- cid ПЕРЕДАЁТСЯ, а не генерируется на каждом шаге: payment-service НЕ создаёт свой id — берёт из события.
- Конверт НЕСЁТ correlationId (поле) И Kafka-заголовок — дублирование намеренно (self-contained событие).

</details>

## Эталонное решение (сниппеты из reference/v1.0)

Полный просмотр файла эталона (ветка `main` / тег `reference/v1.0` — эталон, не изменять):

```bash
git show reference/v1.0:common/src/main/java/com/example/mq/common/observation/CorrelationIdFilter.java
git show reference/v1.0:common/src/main/java/com/example/mq/common/observation/CorrelationContext.java
```

Ключевые места:

- `common/src/main/java/com/example/mq/common/observation/CorrelationIdFilter.java` — `class CorrelationIdFilter`
- `common/src/main/java/com/example/mq/common/observation/CorrelationContext.java` — `class CorrelationContext`

## Самопроверка

- Логи: grep 'cid-t23' — строки во ВСЕХ сервисах с одним id.
- psql: orders.correlation_id = '...'.

## Подшаг «Ваш тест»

Добавь ассерт: [cid] есть в логах payment-service (не только order).
