# Задача 38: Kafka Connect (source/sink, DLQ, pause/resume)

> Блок: **Брокеры и экосистема** | Тег: `task38` | Тест: `Task38Test` | Docker: да (Testcontainers: Kafka + Postgres + Connect)

## Цель

Kafka Connect: file source -> тема ({schema,data}), JDBC sink -> Postgres (upsert по key, DDL из схемы), poison -> DLQ (tolerance=all, connect-error-*), pause/resume без потерь, offsets reset + upsert = effectively-once.

## Теория (5–10 минут)

- Kafka Connect — «интеграция без кода»: source (внешний -> Kafka) + sink (Kafka -> внешний). Worker (процесс) + REST API (управление без kafka-connect-зависимостей).
- File source (FileStreamSource): файл -> тема (append). Offsets (KIP-106) — «сколько прочитано» (connect-offsets). Append +5 -> +5 (offsets «помнит»).
- JDBC sink: тема -> Postgres (upsert по key, DDL из схемы). at-least-once + idempotent upsert = effectively-once (reset offsets -> 20 строк, не 40).
- Poison: errors.tolerance=none -> task FAILED (очередь встаёт, lag); tolerance=all + DLQ -> поток идёт, poison в DLQ (connect-error-*).
- Pause/resume: без потерь (lag=10, resume -> +10 строк).

## ТЗ (что нужно сделать)

- ConnectRestClient: REST к worker'у (8083) — клиент, ОСТАВИТЬ.
- ConnectScenarios: сценарии (solution).
- ConnectLab/ConnectConstants/ConnectContext: инфраструктура.
- Compose-профиль connect: kafka-connect + connect-postgres, infra/connect/*.

## Тест (что проверяет)

- File source -> 10 записей в теме ({schema,data}), append +5 -> +5 (offsets помнит).
- Sink topic->Postgres: 20 записей -> 20 строк (upsert по key, DDL из схемы — SQL-проверка).
- Poison: tolerance=none -> task FAILED, очередь встаёт (lag); tolerance=all + connect.dlq -> поток идёт, poison в DLQ (connect-error-*).
- Pause -> lag=10, resume -> +10 строк без потерь/дублей.
- Offsets reset + reprocess -> 20 строк (не 40: effectively-once через upsert).

## Как работает тест

connect-lab (test): ConnectLabIntegrationTest (9 шагов), ConnectRestClientTest (unit). Testcontainers: Kafka (2 listener'а) + Postgres + Connect worker (CMD kafka-connect.sh).

## Подсказки (спойлер)

<details>
<summary>раскрыть</summary>

- {schema,data} — «Confluent-диалект» (JSON + schema). НЕ «plain JSON» (sink должен знать schema для DDL).
- Offsets — в connect-offsets (KIP-106): «сколько прочитано из файла/темы». Reset = «перечитать» (reprocess).
- Upsert (по key) — «INSERT ... ON CONFLICT DO UPDATE»: дубль = «обнови» (не «вставь 2 строки»). Effectively-once.
- Pause/resume — «без потерь»: сообщения «стоят» в теме (lag), resume -> «продолжить» (не «перечитать с нуля»).

</details>

## Эталонное решение (сниппеты из reference/v1.0)

Полный просмотр файла эталона (ветка `main` / тег `reference/v1.0` — эталон, не изменять):

```bash
git show reference/v1.0:connect-lab/src/main/java/com/example/mq/connectlab/lab/ConnectScenarios.java
git show reference/v1.0:connect-lab/src/main/java/com/example/mq/connectlab/lab/ConnectRestClient.java
git show reference/v1.0:connect-lab/src/test/java/com/example/mq/connectlab/lab/ConnectLabIntegrationTest.java
```

Ключевые места:

- `connect-lab/src/main/java/com/example/mq/connectlab/lab/ConnectScenarios.java` — `class ConnectScenarios`
- `connect-lab/src/main/java/com/example/mq/connectlab/lab/ConnectRestClient.java` — `class ConnectRestClient`
- `connect-lab/src/test/java/com/example/mq/connectlab/lab/ConnectLabIntegrationTest.java` — `class ConnectLabIntegrationTest`

## Самопроверка

- REST: /connector-plugins, /connectors, /connectors/{name}/status.
- Postgres: count строк (upsert).
- Контроль: pause/resume (lag).

> ⚠️ Testcontainers: Kafka c 2 listener'ами + Postgres + Connect worker. Альтернатива: docker compose --profile connect (ручная лаборатория).

## Подшаг «Ваш тест»

Добавь ассерт: offsets reset + reprocess -> count == 20 (не 40 — effectively-once).
