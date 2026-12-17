# Задача 07: Dead-letter queue (DLQ)

> Блок: **База (выпуск после 14)** | Тег: `task07` | Тест: `Task07Test` | Docker: да (RabbitMQ, Postgres)

## Цель

Тотальное (non-retryable) сбой -> сообщение в DLQ с метаданными x-death; исходная очередь НЕ блокируется; DeadLetterListener логирует и ack'ит.

## Теория (5–10 минут)

- DLQ — «морг» сообщений: туда уходит то, что нельзя (или не хочется) пробовать вечно. В production DLQ всегда существует ДО того, как появится первый труп.
- x-death — заголовок, который broker добавляет при dead-letter'ing: count, reason (rejected/expired), exchange, routing_key, queue.
- Почему DLQ, а не «выбросить»: событие = факт бизнеса. «Битое» сообщение — это баг producer'а или эволюция схемы; выбросить = потерять деньги/состояние.
- Поток не блокируется: poison-сообщение ушло в DLQ, следующее обрабатывается сразу (head-of-line blocking не образуется).

## ТЗ (что нужно сделать)

- RabbitTopology: DLX (orders.exchange.dlx) + DLQ-очереди (orders.dlq) + dead-letter-аргументы (x-dead-letter-exchange/routing-key) на исходных очередях.
- payment listener: NonRetryableException -> nack requeue=false (без retry).
- order-service: DeadLetterListener на DLQ (лог + ack).

## Тест (что проверяет)

- decline-all (non-retryable): сообщение в orders.dlq с x-death (count, exchange, routing key);
- Исходная очередь пуста; последующие ВАЛИДНЫЕ сообщения обрабатываются (очередь не заблокирована).

## Как работает тест

Simulator decline-all + чтение DLQ прямым AMQP-клиентом (Amqp helper).

## Подсказки (спойлер)

<details>
<summary>раскрыть</summary>

- DLQ-очередь НЕ должна быть привязана обратно к обычному exchange — это «мёртвая» зона: читают только человек/инструмент (или replay — в Kafka-задачах).
- reason в x-death: rejected (nack), expired (TTL), no-consumer (очередь удалена) — диagnoz по-разному.

</details>

## Эталонное решение (сниппеты из reference/v1.0)

Полный просмотр файла эталона (ветка `main` / тег `reference/v1.0` — эталон, не изменять):

```bash
git show reference/v1.0:common/src/main/java/com/example/mq/common/rabbit/RabbitTopology.java
git show reference/v1.0:order-service/src/main/java/com/example/mq/order/events/DeadLetterListener.java
```

Ключевые места:

- `common/src/main/java/com/example/mq/common/rabbit/RabbitTopology.java` — `dlx`
- `order-service/src/main/java/com/example/mq/order/events/DeadLetterListener.java` — `class DeadLetterListener`

## Самопроверка

- RabbitMQ UI: очередь orders.dlq -> Get messages -> заголовок x-death (reason/rejected).
- `rabbitmqctl list_queues name messages` — исходная очередь пуста.

## Подшаг «Ваш тест»

Добавь ассерт: x-death.reason == "rejected" и x-death.count == 1 в DLQ-сообщении.
