# Задача 06: Retry с backoff (retry-очереди)

> Блок: **База (выпуск после 14)** | Тег: `task06` | Тест: `Task06Test` | Docker: да (RabbitMQ, Postgres)

## Цель

Обработка transient-сбоев: nack -> retry-очередь с TTL + DLX -> повтор через задержку (экспоненциальный backoff), счётчик x-retry-count; после снятия сбоя — успех. После max-retries — DLQ (задача 7).

## Теория (5–10 минут)

- Ретрай «из кода» (Thread.sleep в listener'е) — зло: блокирует поток и не переживает рестарт. Retry-очередь — «внешний таймер»: broker держит сообщение и возвращает через TTL.
- Классическая схема: main-очередь --(nack requeue=false)--> retry-очередь (TTL + DLX на main) --(TTL протух)--> обратно в main. Каждый проход — новый TTL (backoff: 100 -> 200 -> 400 мс).
- x-retry-count — заголовок, который consumer увеличивает при каждом nack: «сколько уже попыток».
- Почему не «nack requeue=true»: сообщение вернётся в начало очереди и consumer сразу возьмёт его снова — retry без задержки = retry-лавина.

## ТЗ (что нужно сделать)

- RabbitTopology: retry-очереди (TTL + x-dead-letter-exchange на исходную).
- payment listener: при TransientException — записать x-retry-count+1, TTL по backoff, nack requeue=false.
- После max-retries — в DLQ (RETRY_EXHAUSTED).

## Тест (что проверяет)

- fail-all: N попыток с экспоненциальным backoff (задержки видны по времени / x-retry-count растёт: 1, 2, 3).
- После снятия сбоя — платёж COMPLETED, событие обработано ровно один раз.

## Как работает тест

Simulator fail-all/clear + наблюдение за заголовками (x-retry-count) и времёнми обработки (Wait.untilTrue с интервалом).

## Подсказки (спойлер)

<details>
<summary>раскрыть</summary>

- TTL в retry-очереди задаётся АРГУМЕНТОМ очереди (x-message-ttl) — но backoff нужен РАЗНЫЙ на каждой попытке: поэтому TTL чаще задаётся заголовком сообщения (x-message-ttl), а очередь — только с DLX.
- Счётчик попыток храни в заголовке — сообщения «безлики», память о попытках — только в самом сообщении.

</details>

## Эталонное решение (сниппеты из reference/v1.0)

Полный просмотр файла эталона (ветка `main` / тег `reference/v1.0` — эталон, не изменять):

```bash
git show reference/v1.0:common/src/main/java/com/example/mq/common/rabbit/RabbitTopology.java
git show reference/v1.0:payment-service/src/main/java/com/example/mq/payment/events/OrderCreatedListener.java
```

Ключевые места:

- `common/src/main/java/com/example/mq/common/rabbit/RabbitTopology.java` — `retry`
- `payment-service/src/main/java/com/example/mq/payment/events/OrderCreatedListener.java` — `x-retry-count`

## Самопроверка

- RabbitMQ UI: retry-очереди (TTL видно в arguments), заголовки сообщений (x-retry-count).
- Логи: времена попыток: ~0мс, ~100мс, ~300мс (экспонента 100/200/400).

## Подшаг «Ваш тест»

Добавь ассерт: x-retry-count в сообщении, который в итоге обработался, == 3 (максимум попыток).
