# mq-study — брокеры сообщений на Java (учебная ветка)

Постепенное освоение **RabbitMQ** и **Apache Kafka**: producer/consumer, очереди и
exchange, ack/retry/DLQ, outbox, партиции/ключи/консумер-группы, идемпотентность,
saga, наблюдаемость, exactly-once, resilience, нагрузочные тесты, безопасность,
Kafka Streams и Kafka Connect.

**Ветка `learn` — учебная**: решения вырезаны (заглушки), каждый концепт — отдельное
задание 01–38. Эталонное решение — ветка `main` / тег `reference/v1.0`
(не изменять; смотреть: `git show reference/v1.0:<путь>`).

## Как учиться

```bash
git checkout learn                     # рабочая ветка
mvn test -pl tasks                     # все задания (текущее — красное, остальные skipped/@Disabled)
mvn test -Dgroups=current -pl tasks    # только текущее задание
mvn test -Dgroups=taskNN -pl tasks     # конкретное задание (NN = 01..38)
scripts\run-task.cmd N                 # то же по номеру (Windows cmd)
```

Цикл на каждом задании:

1. Прочитай `docs/tasks/taskNN.md` — цель → теория (5–10 мин) → ТЗ → что проверяет тест.
2. Запусти `mvn test -Dgroups=taskNN -pl tasks` — тест **красный** с наводящими
   сообщениями (AssertJ `.as("задача NN: ...")`).
3. Реши задание (код в сервисах/конфиге), сравнивая с эталоном
   (`git show reference/v1.0:<путь>` — ссылки в taskNN.md).
4. Тест **зелёный** → выполни шаблон «Переход» (см. `docs/tasks/README.md`) → следующая задача.

Статусы тестов:

- 🔴 **красный** — задание не решено (заглушки/ассерты). Надо решать.
- ⚪ **skipped** — не запущен Docker (тесты на Testcontainers). Не ошибка:
  запусти Docker либо `docker compose --profile <name> up -d`
  (профили: `security`, `connect`, `observability` — для ручных лабораторий).
- 🟢 **зелёный** — задание решено.

## Задания (38)

| Блок | Задачи | Тема |
|---|---|---|
| База | 01–14 | RabbitMQ (routing, ack, retry, DLQ, confirms) + Kafka (topics, partitions, groups, offsets, DLT) |
| Надёжность | 15–21 | Идемпотентность (consumer/business/DB), outbox, saga (happy + компенсация), конкуренция |
| Продвинутый | 22–29 | Контракты/версии, correlationId, метрики, lag, backpressure, recovery, финальный инцидент |
| Экосистема | 30–38 | Idempotent/transactional producer, delivery semantics, resilience, load, security, Streams, Connect |

Полная таблица с командами и шаблонами промтов — [`docs/tasks/README.md`](docs/tasks/README.md).
Чек-лист прогресса — [`docs/tasks/progress.md`](docs/tasks/progress.md).
Карта задач и «что вырезано» — [`docs/learning-map.md`](docs/learning-map.md).

## Стек

Java 17, Spring Boot 3.3, Maven (multi-module), PostgreSQL 16, RabbitMQ 3.13,
Apache Kafka 3.7 (KRaft), JUnit 5, Testcontainers, Micrometer/Prometheus.

## Полезные команды

```bash
export JAVA_HOME="C:/tools/jdk-17"    # Windows (cmd/pwsh)
mvn clean test                        # полная сборка (все модули)
mvn test -Dgroups='!current' -pl tasks   # все, кроме текущего (проверка «ничего не сломалось»)
mvn test -Dgroups=current -pl tasks      # текущее задание
```

Застрял — шаблон «Застыл» в `docs/tasks/README.md` (описание + вывод красного теста;
получишь подсказку, а не решение).
