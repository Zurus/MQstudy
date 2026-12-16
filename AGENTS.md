# AGENTS.md — правила для AI-агента (D:/study/MQ)

## Язык (обязательно)
- Всегда отвечай на русском языке.
- Внутренние рассуждения (thinking) — тоже на русском.
- Английский — только там, где необходимо: команды, кодовые имена, API, тексты ошибок.
- Комментарии в коде, javadoc и commit-сообщения — на русском (стиль истории репозитория).

## Проект
- Учебный репозиторий по message-очередям (RabbitMQ + Kafka): Java 17, Spring Boot,
  Maven (13 модулей). Учебные задачи 01–38 — в `docs/learning-map.md`,
  промпты фаз — в `docs/learning-prompts.md`.
- Ветки: `learn` — рабочая (решение задач); `main` и тег `reference/v1.0` — эталон,
  НЕ изменять (читать через `git show reference/v1.0:<path>`).
- Commit-стиль: `[study] [learn] learn: <фаза> - <описание>`.

## Среда и сборка
- Java 17: `export JAVA_HOME="C:/tools/jdk-17"`; Maven 3.9.7.
- Полная сборка от root: `mvn clean test` (все 13 модулей).
- Одно учебное задание: `mvn test -Dgroups=taskNN -pl tasks` (или `scripts/run-task.cmd N`).
- Текущее задание: `mvn test -Dgroups=current -pl tasks`;
  «все, кроме текущего»: `mvn test -Dgroups='!current' -pl tasks`.
- Docker в этой среде НЕ установлен: Testcontainers-тесты ожидаемо `skipped`
  (DockerCondition) — это не ошибка.

## Тесты учебных заданий (модуль tasks)
- Имя: `TaskNNTest` (package `com.example.mq.tasks`), `@Tag("taskNN")`,
  `@EnabledIf("com.example.mq.tasks.test.DockerCondition#isDockerAvailable")`.
- Текущее задание — `@Tag("current")` и БЕЗ `@Disabled`; остальные — `@Disabled`
  с наводящим сообщением («задача NN: ...»). При переходе к задаче NN+1: убрать
  `@Disabled` с TaskNN+1, добавить `@Disabled` в TaskNN, перенести `@Tag("current")`.
- Результат проверяется НАПРЯМУЮ (AMQP/Kafka-клиент, SQL, management API);
  REST используется только как вход (например, `POST /api/orders`).
- Наводящие сообщения: `Wait.untilTrue(...)` + AssertJ `.as("задача NN: ...")`,
  формат-маркеры только `%s`.
- Тестовая инфраструктура в `com.example.mq.tasks.test` (`TaskContainers`,
  `ServiceApps`, `TestProps`, `Sql`, `Wait`, `KafkaOps`, `Amqp`); общие контейнеры
  (Postgres/Rabbit/Kafka) стартуют в `@BeforeAll` класса, закрываются в `@AfterAll`.
