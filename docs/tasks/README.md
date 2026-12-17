# Учебные задания (38)

Каждое задание — тест `TaskNNTest` (пакет `com.example.mq.tasks`), тег `taskNN`.
Текущее задание помечено `@Tag("current")` и **без** `@Disabled`; остальные — `@Disabled`.

## Блоки

- **01–14** — База (выпуск после 14)
- **15–21** — Надёжность и согласованность
- **22–29** — Продвинутый
- **30–38** — Брокеры и экосистема

«Выпуск» — после задачи 14 (блок «База»).

## Как учиться

```text
git checkout learn                    # рабочая ветка (main/reference — эталон, не трогать)
mvn test -pl tasks                    # все задания (текущее — красное, остальные skipped/@Disabled)
mvn test -Dgroups=current -pl tasks   # только текущее задание
mvn test -Dgroups=taskNN -pl tasks    # конкретное задание (NN = 01..38)
scripts\run-task.cmd N                # то же самое, по номеру (Windows)
```

Цикл:

1. Прочитай `docs/tasks/taskNN.md` (цель → теория → ТЗ → тест).
2. Запусти `mvn test -Dgroups=taskNN -pl tasks` — тест красный, наводящие сообщения (`Wait.untilTrue`).
3. Реши задачу (код сервисов/конфига).
4. Тест зелёный → «задание сделано» (шаблон перехода ниже) → следующая.

Статусы:

- 🔴 **красный** = задание не решено (заглушки бросают `UnsupportedOperationException` / ассерты не проходят) — надо решать.
- ⚪ **skipped** = не запущен Docker (тесты на Testcontainers). Это НЕ ошибка: подними
  `docker compose --profile ... up -d` либо убедись, что Docker запущен (Testcontainers поднимет сам).
- 🟢 **зелёный** = задание решено.

## Таблица заданий

| № | Название | Тест | Тег | Команда | Статус до | Статус после |
|---|---|---|---|---|---|---|
| 01 | Первое сообщение (RabbitMQ) | `Task01Test` | `task01` | `mvn test -Dgroups=task01 -pl tasks` | 🔴 **current** (активно) | 🟢 зелёный |
| 02 | Routing: direct / topic / fanout | `Task02Test` | `task02` | `mvn test -Dgroups=task02 -pl tasks` | 🔴 красный / ⚪ skipped (без Docker) | 🟢 зелёный |
| 03 | Платёжный поток (полный Rabbit E2E) | `Task03Test` | `task03` | `mvn test -Dgroups=task03 -pl tasks` | 🔴 красный / ⚪ skipped (без Docker) | 🟢 зелёный |
| 04 | Manual ACK | `Task04Test` | `task04` | `mvn test -Dgroups=task04 -pl tasks` | 🔴 красный / ⚪ skipped (без Docker) | 🟢 зелёный |
| 05 | Prefetch (ограничение in-flight) | `Task05Test` | `task05` | `mvn test -Dgroups=task05 -pl tasks` | 🔴 красный / ⚪ skipped (без Docker) | 🟢 зелёный |
| 06 | Retry с backoff (retry-очереди) | `Task06Test` | `task06` | `mvn test -Dgroups=task06 -pl tasks` | 🔴 красный / ⚪ skipped (без Docker) | 🟢 зелёный |
| 07 | Dead-letter queue (DLQ) | `Task07Test` | `task07` | `mvn test -Dgroups=task07 -pl tasks` | 🔴 красный / ⚪ skipped (без Docker) | 🟢 зелёный |
| 08 | Publisher Confirms | `Task08Test` | `task08` | `mvn test -Dgroups=task08 -pl tasks` | 🔴 красный / ⚪ skipped (без Docker) | 🟢 зелёный |
| 09 | Poison-сообщения | `Task09Test` | `task09` | `mvn test -Dgroups=task09 -pl tasks` | 🔴 красный / ⚪ skipped (без Docker) | 🟢 зелёный |
| 10 | Первое сообщение (Kafka) | `Task10Test` | `task10` | `mvn test -Dgroups=task10 -pl tasks` | 🔴 красный / ⚪ skipped (без Docker) | 🟢 зелёный |
| 11 | Партиции и key | `Task11Test` | `task11` | `mvn test -Dgroups=task11 -pl tasks` | 🔴 красный / ⚪ skipped (без Docker) | 🟢 зелёный |
| 12 | Consumer groups | `Task12Test` | `task12` | `mvn test -Dgroups=task12 -pl tasks` | 🔴 красный / ⚪ skipped (без Docker) | 🟢 зелёный |
| 13 | Offsets и manual commit | `Task13Test` | `task13` | `mvn test -Dgroups=task13 -pl tasks` | 🔴 красный / ⚪ skipped (без Docker) | 🟢 зелёный |
| 14 | Retry и DLT в Kafka | `Task14Test` | `task14` | `mvn test -Dgroups=task14 -pl tasks` | 🔴 красный / ⚪ skipped (без Docker) | 🟢 зелёный |
| 15 | Идемпотентный consumer (маркер eventId) | `Task15Test` | `task15` | `mvn test -Dgroups=task15 -pl tasks` | 🔴 красный / ⚪ skipped (без Docker) | 🟢 зелёный |
| 16 | Business-идемпотентность (UNIQUE в БД) | `Task16Test` | `task16` | `mvn test -Dgroups=task16 -pl tasks` | 🔴 красный / ⚪ skipped (без Docker) | 🟢 зелёный |
| 17 | Transactional outbox | `Task17Test` | `task17` | `mvn test -Dgroups=task17 -pl tasks` | 🔴 красный / ⚪ skipped (без Docker) | 🟢 зелёный |
| 18 | Inbox (маркер saga-событий) | `Task18Test` | `task18` | `mvn test -Dgroups=task18 -pl tasks` | 🔴 красный / ⚪ skipped (без Docker) | 🟢 зелёный |
| 19 | Saga: happy path | `Task19Test` | `task19` | `mvn test -Dgroups=task19 -pl tasks` | 🔴 красный / ⚪ skipped (без Docker) | 🟢 зелёный |
| 20 | Saga: компенсация | `Task20Test` | `task20` | `mvn test -Dgroups=task20 -pl tasks` | 🔴 красный / ⚪ skipped (без Docker) | 🟢 зелёный |
| 21 | Конкуренция (гонки и @Version) | `Task21Test` | `task21` | `mvn test -Dgroups=task21 -pl tasks` | 🔴 красный / ⚪ skipped (без Docker) | 🟢 зелёный |
| 22 | Версионирование событий (Event Versioning) | `Task22Test` | `task22` | `mvn test -Dgroups=task22 -pl tasks` | 🔴 красный / ⚪ skipped (без Docker) | 🟢 зелёный |
| 23 | CorrelationId (сквозной трейсинг) | `Task23Test` | `task23` | `mvn test -Dgroups=task23 -pl tasks` | 🔴 красный / ⚪ skipped (без Docker) | 🟢 зелёный |
| 24 | Метрики (Prometheus) | `Task24Test` | `task24` | `mvn test -Dgroups=task24 -pl tasks` | 🔴 красный / ⚪ skipped (без Docker) | 🟢 зелёный |
| 25 | Observability (E2E-latency + process.time) | `Task25Test` | `task25` | `mvn test -Dgroups=task25 -pl tasks` | 🔴 красный / ⚪ skipped (без Docker) | 🟢 зелёный |
| 26 | Consumer lag | `Task26Test` | `task26` | `mvn test -Dgroups=task26 -pl tasks` | 🔴 красный / ⚪ skipped (без Docker) | 🟢 зелёный |
| 27 | Backpressure | `Task27Test` | `task27` | `mvn test -Dgroups=task27 -pl tasks` | 🔴 красный / ⚪ skipped (без Docker) | 🟢 зелёный |
| 28 | Recovery (DLT replay, Outbox replay, Recovery endpoint) | `Task28Test` | `task28` | `mvn test -Dgroups=task28 -pl tasks` | 🔴 красный / ⚪ skipped (без Docker) | 🟢 зелёный |
| 29 | Финальный учебный инцидент | `Task29Test` | `task29` | `mvn test -Dgroups=task29 -pl tasks` | 🔴 красный / ⚪ skipped (без Docker) | 🟢 зелёный |
| 30 | Idempotent producer + transactional outbox | `Task30Test` (создать в P11) | `task30` | `mvn test -Dgroups=task30 -pl tasks` | ⬜ тест ещё не создан (P11) | 🟢 зелёный |
| 31 | Delivery Semantics Lab (4 режима × crash) | `Task31Test` (создать в P11) | `task31` | `mvn test -Dgroups=task31 -pl tasks` | ⬜ тест ещё не создан (P11) | 🟢 зелёный |
| 32 | Rate Limiter + Circuit Breaker | `Task32Test` (создать в P11) | `task32` | `mvn test -Dgroups=task32 -pl tasks` | ⬜ тест ещё не создан (P11) | 🟢 зелёный |
| 33 | Load (N ордеров -> lag=0, drain) | `Task33Test` (создать в P11) | `task33` | `mvn test -Dgroups=task33 -pl tasks` | ⬜ тест ещё не создан (P11) | 🟢 зелёный |
| 34 | Security: Auth (SASL/ACL + vhost/permissions) | `Task34Test` (создать в P11) | `task34` | `mvn test -Dgroups=task34 -pl tasks` | ⬜ тест ещё не создан (P11) | 🟢 зелёный |
| 35 | Security: TLS + Fault Tolerance (RF=3, quorum) | `Task35Test` (создать в P11) | `task35` | `mvn test -Dgroups=task35 -pl tasks` | ⬜ тест ещё не создан (P11) | 🟢 зелёный |
| 36 | Kafka Streams: агрегация (stateful) | `Task36Test` (создать в P11) | `task36` | `mvn test -Dgroups=task36 -pl tasks` | ⬜ тест ещё не создан (P11) | 🟢 зелёный |
| 37 | Kafka Streams: окна (tumbling) + late | `Task37Test` (создать в P11) | `task37` | `mvn test -Dgroups=task37 -pl tasks` | ⬜ тест ещё не создан (P11) | 🟢 зелёный |
| 38 | Kafka Connect (source/sink, DLQ, pause/resume) | `Task38Test` (создать в P11) | `task38` | `mvn test -Dgroups=task38 -pl tasks` | ⬜ тест ещё не создан (P11) | 🟢 зелёный |

Мета-задачи (написать IT с нуля): `Task14MetaTest`, `Task21MetaTest`, `Task29MetaTest` — тег `meta`.

## Шаблон промта «Переход» (после сделанного задания)

```text
Задание N выполнено, тест зелёный (вывод mvn test прилагаю).
1) Включи задачу N+1: снять @Disabled на TaskNN+1Test, перенести @Tag("current")
   с TaskNT на TaskNN+1Test.
2) Обновить docs/tasks/progress.md.
3) Commit: «task N: done, active N+1».
4) Отчёт: что изменилось, команда для нового задания, 1 абзац — что нового в тесте.
Моё решение не ревьюить, если не попрошу.
```

## Шаблон промта «Застыл»

```text
Я застрял в задании N: [описание, вывод красного теста, мой код].
Посмотри МОЙ код, скажи, где я не туда иду и почему тест красный.
Решение не писать полностью — только подсказку.
```
