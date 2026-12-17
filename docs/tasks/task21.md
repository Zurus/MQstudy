# Задача 21: Конкуренция (гонки и @Version)

> Блок: **Надёжность и согласованность** | Тег: `task21` | Тест: `Task21Test` | Docker: да (Kafka, 2–3× Postgres)

## Цель

Гонки обработки: 2 инстанса payment (разные consumer-группы) получают одинаковые события -> ровно 1 платёж (проигравший гонку — no-op); N параллельных резервов с малым остатком -> без двойных резервов, available >= 0. Optimistic locking (@Version) + unique = арбитры.

## Теория (5–10 минут)

- Гонка: 2 процесса одновременно «берут» одно и то же событие/ресурс. Без защиты: 2 платежа / отрицательный остаток.
- Оптимистичная блокировка: @Version на сущности. UPDATE ... WHERE version = N; проигравший получает 0 строк -> OptimisticLockException -> «кто-то опередил».
- Unique (задача 16) — второй арбитр: даже без @Version дубль встанет на UNIQUE. Вместе — полная защита.
- Параллельные резервы: «уменьшить на 1» — гонка read-modify-write. Защита: UPDATE ... WHERE available >= q (условный update) или пессимистичный lock. Итог: available >= 0 ВСЕГДА.

## ТЗ (что нужно сделать)

- payment: обработка OrderCreated с @Version + catch OptimisticLockException -> no-op.
- inventory: условный update (available >= q) + unique(order_id, product_id).

## Тест (что проверяет)

- 2 инстанса payment (2 Spring-контекста, одна тема) -> N одинаковых событий -> ровно 1 платёж и 1 refund.
- N параллельных резервов одного товара (малый остаток) -> ровно 1 резерв, 1 движение остатка, available >= 0.

## Как работает тест

ServiceApps: 2 инстанса PaymentApplication с РАЗНЫМИ consumer-группами (одна тема — оба читают все). Параллельные резервы — пул потоков producer'ов на inventory.events.

## Подсказки (спойлер)

<details>
<summary>раскрыть</summary>

- Почему 2 ГРУППЫ (а не 2 consumer'а в одной): в одной группе партицию читает один — гонки не будет. Разные группы = «двое думают, что они одни».
- «no-op» проигравшего — НЕ ошибка: это НОРМАЛЬНЫЙ исход гонки (WARN в логе).

</details>

## Эталонное решение (сниппеты из reference/v1.0)

Полный просмотр файла эталона (ветка `main` / тег `reference/v1.0` — эталон, не изменять):

```bash
git show reference/v1.0:payment-service/src/main/java/com/example/mq/payment/domain/Payment.java
git show reference/v1.0:inventory-service/src/main/java/com/example/mq/inventory/service/InventoryService.java
```

Ключевые места:

- `payment-service/src/main/java/com/example/mq/payment/domain/Payment.java` — `@Version`
- `inventory-service/src/main/java/com/example/mq/inventory/service/InventoryService.java` — `available >=`

## Самопроверка

- psql: count(payments) == 1 на N доставленных событий.
- psql: inventory.available >= 0, count(reservations) == 1.

## Подшаг «Ваш тест»

Добавь ассерт: available + reserved == initialStock (инвариант инвентаря).

## Мета-задача

Есть Task21MetaTest (@Tag meta): написать этот IT с нуля — «2 инстанса, одна тема, ровно 1 платёж».
