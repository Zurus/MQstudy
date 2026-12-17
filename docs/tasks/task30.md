# Задача 30: Idempotent producer + transactional outbox

> Блок: **Брокеры и экосистема** | Тег: `task30` | Тест: `Task30Test` | Docker: да (Kafka, 2× Postgres)

## Цель

Idempotent producer в сервисах (enable.idempotence: retry + дедупликация на брокере, порядок per-partition) и TRANSACTIONAL path outbox-relay: 2 события одного aggregate -> одна Kafka-транзакция -> read_committed consumer видит их атомарно (оба или ничего).

## Теория (5–10 минут)

- Idempotent producer: enable.idempotence=true + acks=all. Producer ставит каждому сообщению sequence number; broker (PID = producer id) дедуплицирует повторы ПОСЛЕ retry. Свойство: ни дублей, ни потерь, порядок внутри партиции — при retry'ах producer'а.
- Transactional outbox: relay публикует события из outbox КАК ТРАНЗАКЦИЮ (executeInTransaction): «2 outbox-строки -> 2 события» = 1 транзакция. Commit -> consumer видит оба; abort (сбой) -> read_committed НЕ видит никаких (aborted-записи невидимы).
- read_committed (isolation.level) — consumer-сторона: видит только COMMIT-nутые транзакции. Без него aborted-хвост мог бы «пробиться».
- Почему «эффективно once», а не «точно once»: бизнес-идемпотентность (15/16) всё ещё нужна — EOS не отменяет дубли доставки (только дубли записей).

## ТЗ (что нужно сделать)

- KafkaConfig (order/payment/inventory): producerFactory с enable.idempotence (app.mq.producer.idempotent, default true) + transactional (transactionIdPrefix, KafkaTransactionManager, TransactionTemplate).
- OutboxRelay: transactional path — executeInTransaction: batch outbox -> producer.beginTransaction/send.../commitTransaction; ack -> PROCESSED.
- consumer'ы: isolation.level=read_committed (MqProperties.Consumer).

## Тест (что проверяет)

- (a) N отправок с принудительным retry (reconnect broker) -> в теме НЕТ дублей (уникальные записи), порядок внутри партиции сохранён.
- (b) 2 события одного aggregate -> read_committed consumer видит их атомарно (оба или ничего); сбой посреди транзакции -> abort (read_committed ничего не видит); после retry — ровно по одному.

## Как работает тест

order (test): TransactionalOutboxIntegrationTest (этап 13), exactly-once-lab (test): ExactlyOnceLabIntegrationTest (частично). TestKafkaBroker (reconnect) + KafkaOps (read_committed consumer).

## Подсказки (спойлер)

<details>
<summary>раскрыть</summary>

- PID (Producer ID) — идентификатор idempotent-производителя; при retry broker по (PID, partition, sequence) понимает, что запись уже есть.
- transactional.id — префикс; фабрика добавляет суффикс (transactionCapable).
- transaction.timeout (broker) — «максимум жизни» транзакции: длиннее — транзакция abort'ится как expired.

</details>

## Эталонное решение (сниппеты из reference/v1.0)

Полный просмотр файла эталона (ветка `main` / тег `reference/v1.0` — эталон, не изменять):

```bash
git show reference/v1.0:order-service/src/main/java/com/example/mq/order/events/KafkaConfig.java
git show reference/v1.0:order-service/src/main/java/com/example/mq/order/outbox/OutboxRelay.java
```

Ключевые места:

- `order-service/src/main/java/com/example/mq/order/events/KafkaConfig.java` — `enable.idempotence`
- `order-service/src/main/java/com/example/mq/order/outbox/OutboxRelay.java` — `executeInTransaction`

## Самопроверка

- Логи: PID (producer.id) в start-сообщениях producer'а.
- kafka-console-consumer (read_committed): aborted-записи не видны.

## Подшаг «Ваш тест»

Добавь ассерт: после retry-сценария (a) count уникальных записей == N (ровно).
