# Задача 14: Retry и DLT в Kafka

> Блок: **База (выпуск после 14)** | Тег: `task14` | Тест: `Task14Test` | Docker: да (Kafka, 2× Postgres)

## Цель

Единый Kafka-конвейер обработки событий: все классы сбоев (битый JSON, неизвестный тип, schema-violation, бизнес-ошибка, retry-exhausted, non-retryable) -> DLT с метаданными; оригинал ack'ится ТОЛЬКО после подтверждения, что запись в DLT.

## Теория (5–10 минут)

- В Kafka «nack» = НЕ коммитить offset: запись доставится снова. Bounded retry — N попыток с backoff, потом «умерло» -> DLT (тема-близнец с суффиксом .dlt).
- DLT-запись — это НЕ копия: добавляются заголовки x-dl-source-topic, x-dl-reason (код из DlqReasons), x-dl-attempts. key и тело сохраняются.
- Причины (DlqReasons): INVALID_JSON, UNKNOWN_EVENT_TYPE, SCHEMA_VIOLATION, BUSINESS_RULE_VIOLATION, NON_RETRYABLE, RETRY_EXHAUSTED — «почему умерло».
- Нет head-of-line блокировки: битая запись ушла в DLT, следующая в той же партиции обработана (в отличие от «зависшего» consumer'а).

## ТЗ (что нужно сделать)

- KafkaConsumerPipeline: decode -> validate -> dispatch (success -> ack, transient -> retry с backoff, non-retryable/invalid -> DLT).
- KafkaDlqConfig: бёны DLT-листер'ов (KafkaDeadLetterListener: лог + ack).
- Публикация в DLT — через producer с acks=all; DLT-ack после подтверждения DLT.

## Тест (что проверяет)

- Битый JSON -> DLT (INVALID_JSON), следующая запись той же партиции обработана.
- Transient -> bounded retry (max-retries) -> DLT (RETRY_EXHAUSTED); non-retryable -> DLT (NON_RETRYABLE) без retry.
- DLT-запись: key сохранён, заголовки x-dl-source-topic/x-dl-reason.

## Как работает тест

Payment-service поднят в JVM; «голый» producer публикует битые/валидные записи; DLT читается KafkaOps.awaitRecord.

## Подсказки (спойлер)

<details>
<summary>раскрыть</summary>

- Почему DLT-тема, а не «удалить»: событие = факт, разбор вручную/replay (задача 28) — по материалу из DLT.
- Retry-счётчик — в заголовке (x-retry-count), backoff — паузы между попытками (в Kafka — sleep в обработчике, т.к. «retry-очереди с TTL» из RabbitMQ здесь не применимы).

</details>

## Эталонное решение (сниппеты из reference/v1.0)

Полный просмотр файла эталона (ветка `main` / тег `reference/v1.0` — эталон, не изменять):

```bash
git show reference/v1.0:common/src/main/java/com/example/mq/common/dlq/KafkaConsumerPipeline.java
git show reference/v1.0:common/src/main/java/com/example/mq/common/dlq/DlqReasons.java
```

Ключевые места:

- `common/src/main/java/com/example/mq/common/dlq/KafkaConsumerPipeline.java` — `class KafkaConsumerPipeline`
- `common/src/main/java/com/example/mq/common/dlq/DlqReasons.java` — `class DlqReasons`

## Самопроверка

- kafka-console-consumer по orders.events.dlt: key, заголовки x-dl-*.
- Логи: «N attempts -> DLT, reason=...».

## Подшаг «Ваш тест»

Добавь ассерт: x-dl-attempts в DLT-записи == max-retries (все попытки исчерпаны).

## Мета-задача

Есть Task14MetaTest (@Tag meta): написать этот IT с нуля по описанию — без подсказок из ТЗ, только по README + поведению заглушек.
