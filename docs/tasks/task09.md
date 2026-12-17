# Задача 09: Poison-сообщения

> Блок: **База (выпуск после 14)** | Тег: `task09` | Тест: `Task09Test` | Docker: да (RabbitMQ, Postgres)

## Цель

Обработка «яд» (битый JSON): consumer НЕ блокируется очередью. payment: poison -> DLQ, валидное следующее — обработано. notification: авто-ack, poison логируется и проглатывается (уведомления — «можно потерять»).

## Теория (5–10 минут)

- Poison-сообщение — такое, которое consumer НЕ МОЖЕТ обработать (битый JSON, несовместимая схема). Если retry'ить вечно — очередь «застрянет» на нём (head-of-line blocking).
- Стратегии: (1) в DLQ с логированием (payment: событие = деньги, «мёртвое» сообщение — материал для ручного разбора/replay); (2) проглотить с логиру (notification: уведомление не критично, очередь не должна вставать).
- В RabbitMQ «nack requeue=false» — единственный способ отправить в DLQ (без DLX-аргументов — просто удалить).
- Защита от яда — валидация СХЕМЫ (задача 22) и контракты producer/consumer.

## ТЗ (что нужно сделать)

- payment listener: принимает raw (String/byte[]), parse-ошибка -> DLQ (RETRY_EXHAUSTED/INVALID_JSON), ack'ить ТОЛЬКО после подтверждения, что сообщение в DLQ.
- notification listener: auto-ack, try/catch -> log.error + продолжить.

## Тест (что проверяет)

- Ручная AMQP-публикация битого JSON в payments.order-created -> сообщение уходит в orders.dlq (poison), следующее валидное событие обработано.
- notification: битое в notifications.order-events -> лог + живая очередь.

## Как работает тест

Amqp helper: publish raw-строки (не-JSON) прямо в очередь. Проверка: DLQ (get) + обработка следующего валидного.

## Подсказки (спойлер)

<details>
<summary>раскрыть</summary>

- Ack после DLQ: если «nackнули, но DLQ не приняла» (DLX мёртв) — сообщение потеряно. Правильно: nack requeue=false (broker сам dead-letter'ит) — а уже потом ack DLQ-очереди.
- Лог poison'а должен содержать ПОЛНОЕ сообщение (или его хэш+размер) — иначе разбор невозможен.

</details>

## Эталонное решение (сниппеты из reference/v1.0)

Полный просмотр файла эталона (ветка `main` / тег `reference/v1.0` — эталон, не изменять):

```bash
git show reference/v1.0:payment-service/src/main/java/com/example/mq/payment/events/OrderCreatedListener.java
git show reference/v1.0:notification-service/src/main/java/com/example/mq/notification/events/OrderEventListener.java
```

Ключевые места:

- `payment-service/src/main/java/com/example/mq/payment/events/OrderCreatedListener.java` — `catch`
- `notification-service/src/main/java/com/example/mq/notification/events/OrderEventListener.java` — `catch`

## Самопроверка

- RabbitMQ UI: orders.dlq — 1 сообщение (битое), x-death.reason=rejected.
- Логи notification: ERROR + битый JSON, очередь не застряла.

## Подшаг «Ваш тест»

Добавь ассерт: после poison валидное сообщение обработано (платёж создан) — «очередь не встала».
