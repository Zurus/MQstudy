# Задача 20: Saga: компенсация

> Блок: **Надёжность и согласованность** | Тег: `task20` | Тест: `Task20Test` | Docker: да (Kafka, 3× Postgres)

## Цель

Сбой в середине saga -> компенсация «назад»: нет остатка -> InventoryFailed -> order CANCELLING + OrderCancelled -> payment REFUNDED + PaymentRefunded -> order CANCELLED. Дубль InventoryFailed НЕ запускает вторую компенсацию.

## Теория (5–10 минут)

- Компенсация — «обратная операция»: не откат транзакции (она уже закоммичена!), а новое событие, делающее противоположное (refund отменяет оплату).
- Цепочка компенсации: каждый сервис, сделавший шаг, откатывает СВОЙ шаг, когда получает «отменено». Итог: состояние «как будто не было» + аудит-след (статусы CANCELLING/CANCELLED, REFUNDED).
- Идемпотентность компенсации: дубль InventoryFailed -> ВТОРАЯ компенсация НЕ запускается (guard: уже CANCELLING/CANCELLED; inbox-маркер eventId).

## ТЗ (что нужно сделать)

- inventory: нет остатка -> FAILED + InventoryFailed.
- order: handleInventoryFailed: PAID->CANCELLING + OrderCancelled; handlePaymentRefunded: CANCELLING->CANCELLED.
- payment: OrderCancelled -> REFUNDED + PaymentRefunded.

## Тест (что проверяет)

- Нет остатка (simulator) -> CANCELLED (SQL order), REFUNDED (SQL payment), CANCELLING+OrderCancelled и REFUNDED+PaymentRefunded в темах.
- Дубль InventoryFailed -> вторая компенсация НЕ запускается (1 OrderCancelled, 1 PaymentRefunded).

## Как работает тест

InventorySimulator (out-of-stock) + дубль события producer'ом. readAllSettled: ровно 1 OrderCancelled / 1 PaymentRefunded.

## Подсказки (спойлер)

<details>
<summary>раскрыть</summary>

- Компенсация — ТАКЖЕ saga (может упасть посередине!): идемпотентность + retry на каждом шаге.
- Порядок: сначала «отмена заказа» (бизнес-сигнал), потом «возврат денег» — иначе «вернули деньги, но заказ жив».

</details>

## Эталонное решение (сниппеты из reference/v1.0)

Полный просмотр файла эталона (ветка `main` / тег `reference/v1.0` — эталон, не изменять):

```bash
git show reference/v1.0:order-service/src/main/java/com/example/mq/order/service/OrderService.java
git show reference/v1.0:payment-service/src/main/java/com/example/mq/payment/events/KafkaOrdersEventsListener.java
```

Ключевые места:

- `order-service/src/main/java/com/example/mq/order/service/OrderService.java` — `handleInventoryFailed`
- `payment-service/src/main/java/com/example/mq/payment/events/KafkaOrdersEventsListener.java` — `OrderCancelled`

## Самопроверка

- psql: orders.status = CANCELLED, payments.status = REFUNDED.
- kafka: ровно по 1 OrderCancelled/PaymentRefunded.

## Подшаг «Ваш тест»

Добавь ассерт: после дубля InventoryFailed payments.events НЕ содержит второго PaymentRefunded.
