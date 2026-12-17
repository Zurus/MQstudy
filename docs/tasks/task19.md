# Задача 19: Saga: happy path

> Блок: **Надёжность и согласованность** | Тег: `task19` | Тест: `Task19Test` | Docker: да (Kafka, 3× Postgres)

## Цель

Полная saga (choreography): POST /api/orders -> PAID -> inventory резервирует (RESERVED, available−q/reserved+q) -> InventoryReserved -> order CONFIRMED + OrderConfirmed. Все статусы и события на месте, по одному.

## Теория (5–10 минут)

- Saga = длинная бизнес-транзакция из МНОЖЕСТВА локальных транзакций в разных сервисах. Вместо 2PC — цепочка событий + КОМПЕНСАЦИИ при сбое (задача 20).
- Choreography (vs оркестрация): нет «дирижёра»; каждый сервис реагирует на события. Плюсы: независимость. Минусы: поток сложнее проследить (correlationId, задача 23).
- Инварианты: доступность инвентаря (available >= 0), один резерв на заказ+товар, монотонность статусов заказа.

## ТЗ (что нужно сделать)

- inventory: KafkaPaymentsEventsListener (PaymentCompleted -> резерв + InventoryReserved/Failed).
- order: KafkaInventoryEventsListener (InventoryReserved -> PAID->CONFIRMED + OrderConfirmed).

## Тест (что проверяет)

- E2E (order+payment+inventory, Kafka): заказ с товаром -> CONFIRMED (SQL), платёж COMPLETED (SQL), резерв RESERVED (SQL), available−q/reserved+q.
- Ровно по одному событию каждого типа (OrderCreated, PaymentCompleted, InventoryReserved, OrderConfirmed).

## Как работает тест

3 сервиса + Kafka + 3 PG. KafkaOps.readAllSettled: «ровно N событий» в теме (чтение до успокоения — защита от дублей).

## Подсказки (спойлер)

<details>
<summary>раскрыть</summary>

- Порядок событий в теме — per-key (key=orderId): created -> paid -> reserved -> confirmed. Проверять ПОРЯДОК по offset'ам.
- Резерв — ДО подтверждения: «заплатил, но товара нет» — недопустимо (компенсация — 20).

</details>

## Эталонное решение (сниппеты из reference/v1.0)

Полный просмотр файла эталона (ветка `main` / тег `reference/v1.0` — эталон, не изменять):

```bash
git show reference/v1.0:inventory-service/src/main/java/com/example/mq/inventory/events/KafkaPaymentsEventsListener.java
git show reference/v1.0:order-service/src/main/java/com/example/mq/order/events/KafkaInventoryEventsListener.java
```

Ключевые места:

- `inventory-service/src/main/java/com/example/mq/inventory/events/KafkaPaymentsEventsListener.java` — `class KafkaPaymentsEventsListener`
- `order-service/src/main/java/com/example/mq/order/events/KafkaInventoryEventsListener.java` — `class KafkaInventoryEventsListener`

## Самопроверка

- psql во всех 3 БД: status'ы (PAID/CONFIRMED, COMPLETED, RESERVED).
- kafka: по 1 событию каждого типа (readAllSettled).

## Подшаг «Ваш тест»

Добавь ассерт: в inventory.events ровно 1 InventoryReserved по orderId.
