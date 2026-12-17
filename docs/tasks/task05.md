# Задача 05: Prefetch (ограничение in-flight)

> Блок: **База (выпуск после 14)** | Тег: `task05` | Тест: `Task05Test` | Docker: да (RabbitMQ, Postgres)

## Цель

Настроить prefetch/concurrency и проверить, что broker НЕ кормит consumer'а быстрее, чем тот успевает: in-flight (unacked) <= prefetch.

## Теория (5–10 минут)

- prefetch (basicQos) — сколько unacked-сообщений broker отдаёт ОДНОМУ consumer'у. Больше — не даст. Остальные ждут в очереди.
- Это встроенный механизм backpressure: медленный consumer не «съедает» очередь и не раздувает память; новые сообщения копятся у broker'а, а не в процессе.
- concurrency — несколько потоков consumer'а (каждый со своим prefetch). in-flight <= concurrency * prefetch.
- Если prefetch=1 и обработка медленная — consumer «зависает» на одном сообщении: баланс скорости и нагрузки — настройка под сценарий.

## ТЗ (что нужно сделать)

- payment-service: prefetch=2 (тестовое свойство), concurrency — из конфига (MqProperties.Consumer); медленный consumer через PaymentSimulator.slowDown.

## Тест (что проверяет)

- 10 сообщений + медленный consumer: messages_unacknowledged <= 2 (management API — пик во время обработки).
- После догона: unacked = 0, потерь нет (все 10 обработаны).

## Как работает тест

PaymentSimulator.slowDown (POST /internal/simulator/slowdown?ms=N). Management API: /api/queues/{vhost}/{queue} -> messages_unacknowledged.

## Подсказки (спойлер)

<details>
<summary>раскрыть</summary>

- Измеряй в ЦИКЛЕ (каждые 100-200 мс) — «пик» unacked можно пропустить, если запросить один раз «не вовремя».
- unacked — это НЕ «потеряно»: это «выдано, ждём ack». После догона — 0.

</details>

## Эталонное решение (сниппеты из reference/v1.0)

Полный просмотр файла эталона (ветка `main` / тег `reference/v1.0` — эталон, не изменять):

```bash
git show reference/v1.0:payment-service/src/main/resources/application.yml
git show reference/v1.0:common/src/main/java/com/example/mq/common/MqProperties.java
```

Ключевые места:

- `payment-service/src/main/resources/application.yml` — `prefetch`
- `common/src/main/java/com/example/mq/common/MqProperties.java` — `class Consumer`

## Самопроверка

- RabbitMQ UI: Queues -> messages_unacknowledged (живой график во время всплеска).
- `rabbitmqctl list_queues name messages_ready messages_unacknowledged`.

## Подшаг «Ваш тест»

Добавь ассерт: в конце (после догона) messages_ready = 0 И messages_unacknowledged = 0.
