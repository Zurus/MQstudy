# Задача 31: Delivery Semantics Lab (4 режима × crash)

> Блок: **Брокеры и экосистема** | Тег: `task31` | Тест: `Task31Test` | Docker: да (Kafka)

## Цель

Лаборатория: 4 режима доставки × «60 записей, crash после 40-й, рестарт» — наглядно показать РАЗНИЦУ: at-most-once (потеря), at-least-once (дубль), effectively-once (идемпотентность), EOS in Streams (output=60, aborted хвост пересчитан).

## Теория (5–10 минут)

- AT_MOST_ONCE: commit offset ДО обработки. Краш ПОСЛЕ commit, ДО process = запись ПОТЕРЯНА (lost=1, effects=59). «Дешёвая» доставка — для метрик/телеметрии.
- AT_LEAST_ONCE: process -> commit. Краш ПОСЛЕ process, ДО commit = запись ПОВТОРЕНА (dups=1, effects=61). «Базовый» режим Kafka.
- EFFECTIVELY_ONCE: process -> commit + ИДЕМПОТЕНТНАЯ обработка (маркер eventId). Доставка повторена, но бизнес-эффект — ОДИН (effects=60 уникальных). Это и есть «практический exactly-once» (задачи 15/16).
- EOS (Kafka Streams, read_committed): consumer'ы и producer — в одной Kafka-транзакции. Краш -> транзакция ABORT -> aborted-записи невидимы, offset «отмотан» -> пересчёт: output=60 УНИКАЛЬНЫХ, aborted-хвост не дублируется.
- Вывод лабы: transport-доставка у всех — at-least-once (кроме первого), а бизнес-эффект ровно один — только у effectively-once/EOS. «Exactly-once» — это про БИЗНЕС-ЭФФЕКТ, а не про «сообщения не повторяются».

## ТЗ (что нужно сделать)

- LabRunner: producer acks=all, N consumer'ов, crash (CrashException), рестарт.
- PlainConsumerScenarios: 3 «ручных» режима (plain consumer'ы).
- StreamsEosScenario: Kafka Streams (EOS v2, read_committed output).

## Тест (что проверяет)

- 4 сценария (Each: 60 записей, crash после 40-й, рестарт, дочищает остаток): at-most-once -> lost=1, effects=59; at-least-once -> dups=1, effects=61; effectively-once -> effects=60 УНИКАЛЬНЫХ; EOS (Streams) -> output=60 уникальных, aborted-хвост пересчитан.

## Как работает тест

exactly-once-lab (test): ExactlyOnceLabIntegrationTest — 4 сценария. CrashException — «краш» (processor abort/kill consumer).

## Подсказки (спойлер)

<details>
<summary>раскрыть</summary>

- crashAt — МОМЕНТ, когда consumer «умирает» (после 40-й). Что именно «пропущено/повторено» — зависит от ПОРЯДКА (commit vs process).
- effectively-once — это НЕ «магия Kafka»: это «at-least-once + маркер eventId». Маркер — твоя работа (15).

</details>

## Эталонное решение (сниппеты из reference/v1.0)

Полный просмотр файла эталона (ветка `main` / тег `reference/v1.0` — эталон, не изменять):

```bash
git show reference/v1.0:exactly-once-lab/src/main/java/com/example/mq/exactlyoncelab/lab/PlainConsumerScenarios.java
git show reference/v1.0:exactly-once-lab/src/main/java/com/example/mq/exactlyoncelab/lab/StreamsEosScenario.java
git show reference/v1.0:exactly-once-lab/src/test/java/com/example/mq/exactlyoncelab/lab/ExactlyOnceLabIntegrationTest.java
```

Ключевые места:

- `exactly-once-lab/src/main/java/com/example/mq/exactlyoncelab/lab/PlainConsumerScenarios.java` — `enum Mode`
- `exactly-once-lab/src/main/java/com/example/mq/exactlyoncelab/lab/StreamsEosScenario.java` — `class StreamsEosScenario`
- `exactly-once-lab/src/test/java/com/example/mq/exactlyoncelab/lab/ExactlyOnceLabIntegrationTest.java` — `class ExactlyOnceLabIntegrationTest`

## Самопроверка

- Таблица лабы: lost/dups/effects по 4 режимам (итоговый output).
- Логи: crash, abort, рестарт, дочищение.

## Подшаг «Ваш тест»

Добавь ассерт: at-least-once rawDeliveries == 61 (60 + 1 дубль) И effects == 61.
