# Задача 18: Inbox (маркер saga-событий)

> Блок: **Надёжность и согласованность** | Тег: `task18` | Тест: `Task18Test` | Docker: да (Kafka, 2–3× Postgres)

## Цель

Приёмная сторона saga: событие InventoryReserved обрабатывается ОДИН раз (таблица processed_saga_events) + guard по статусу заказа (CONFIRMED уже был -> no-op). Два уровня против дублей/аномалий.

## Теория (5–10 минут)

- Inbox = «дневник входящего»: для каждого полученного eventId сохраняем факт обработки. Дубль (тот же eventId) = no-op по маркеру.
- Guard по статусу: «уже CONFIRMED» -> новое событие (даже с новым eventId) не должно переопределить состояние. Статусы — конечный автомат, переходы односторонние.
- Почему НУЖНЫ оба уровня: маркер ловит дубль ДОСТАВКИ; guard ловит «повтор по делу» (новое eventId, тот же бизнес-факт) и «ретроспективные» события.

## ТЗ (что нужно сделать)

- OrderService.handleInventoryReserved: saveSagaMarker (eventId) + PAID->CONFIRMED + OrderConfirmed.
- Дубль eventId -> no-op (маркер); новый eventId в CONFIRMED -> no-op (guard).

## Тест (что проверяет)

- InventoryReserved ×2 (тот же eventId) -> PAID->CONFIRMED один раз (1 OrderConfirmed, 1 строка processed_saga_events).
- Дубль с новым eventId в состоянии CONFIRMED -> no-op (guard по статусу).

## Как работает тест

Минимальный saga-хэндлер (полная saga — в 19/20). Producer'ом — два события с одинаковым/разным eventId.

## Подсказки (спойлер)

<details>
<summary>раскрыть</summary>

- «Минимальный хэндлер» — намеренно: задача про inbox, а не про saga-цикл. Сам цикл (reserve->confirm/compensate) — в 19/20.
- Guard = проверка ТЕКУЩЕГО статуса ДО изменения: только из PAID в CONFIRMED.

</details>

## Эталонное решение (сниппеты из reference/v1.0)

Полный просмотр файла эталона (ветка `main` / тег `reference/v1.0` — эталон, не изменять):

```bash
git show reference/v1.0:order-service/src/main/java/com/example/mq/order/service/OrderService.java
git show reference/v1.0:order-service/src/main/java/com/example/mq/order/domain/ProcessedSagaEvent.java
```

Ключевые места:

- `order-service/src/main/java/com/example/mq/order/service/OrderService.java` — `saveSagaMarker`
- `order-service/src/main/java/com/example/mq/order/domain/ProcessedSagaEvent.java` — `class ProcessedSagaEvent`

## Самопроверка

- psql: SELECT * FROM processed_saga_events WHERE event_id=... — 1 строка.
- kafka: ровно 1 OrderConfirmed.

## Подшаг «Ваш тест»

Добавь ассерт: после «дубля с новым eventId» в теме НЕТ второго OrderConfirmed.
