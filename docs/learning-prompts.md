# Серия промтов: превращение проекта в обучающий

Как пользоваться: в НОВОЙ сессии вставляешь: БЛОК КОНТЕКСТА + текст одного промта (P1..P13).
После промта агент обязан отчитаться по пунктам DoD. Убедился — следующий промт в новой сессии.
Промты 3–11 требуют разрешения на запуск Maven — разрешай.

---

## БЛОК КОНТЕКСТА (вставлять в каждую сессию)

Проект: D:/study/MQ. Maven multi-module, Spring Boot 3.3.13, Java 17.
Модули: common, order-service, payment-service, inventory-service, notification-service, audit-service, analytics-service, exactly-once-lab, load-lab, security-lab, connect-lab.
Инфраструктура: docker-compose.yml (профили: postgres, rabbitmq, kafka, observability, security, connect), infra/ (kafka, postgres, security, observability), scripts/ (incident.sh, load-test.sh).
Тесты: JUnit 5, Testcontainers, Awaitility, AssertJ, TestRestTemplate, Flyway (PostgreSQL). Паттерн: @SpringBootTest(RANDOM_PORT) + @EnabledIf DockerCondition#isDockerAvailable (нет Docker = skipped, не красный).

ЦЕЛЬ: превратить эталонный проект в обучающий.
- main = эталон, НЕ ТРОГАТЬ. Тег reference/v1.0.
- learn = учебная ветка: MQ-логика заменена заглушками, компилируется, обучение через 38 задач.

ЗАДАЧИ (38, все на русском, для новичка):
01 RabbitFirstMessage | 02 RabbitRouting (exchange/binding) | 03 RabbitPaymentFlow (E2E: order->payment->inventory->notification) | 04 RabbitManualAck | 05 RabbitPrefetch | 06 RabbitRetry | 07 RabbitDlq | 08 RabbitPublisherConfirms | 09 RabbitPoisonMessage
10 KafkaFirstMessage | 11 KafkaPartitions | 12 KafkaConsumerGroup | 13 KafkaOffset | 14 KafkaRetryDlt
15 IdempotentConsumer | 16 BusinessIdempotency | 17 TransactionalOutbox | 18 Inbox | 19 SagaHappyPath | 20 SagaCompensation | 21 Concurrency
22 EventVersioning | 23 CorrelationId | 24 Metrics | 25 Observability | 26 ConsumerLag | 27 Backpressure | 28 Recovery | 29 FinalIncident
30 IdempotentProducer (acks=all, retries, PID) + read_committed | 31 DeliverySemanticsLab (at-most/at-least/effectively-once/EOS, crash) | 32 RateLimiterCircuitBreaker | 33 LoadTest (throughput, lag, drain, redelivery без дублей) | 34 SecurityAuth (SASL/PLAIN, Kafka ACL, vhost+permissions) | 35 SecurityTlsFaultTolerance (SASL_SSL, AMQPS, RF=3/minISR, quorum queues) | 36 StreamsAggregation (топология, state store, changelog) | 37 StreamsWindows (event-time, окна, late, replay, queryable store) | 38 KafkaConnect (source/sink, offsets, DLQ, pause/resume, effectively-once)

Блоки: 01-14 «База» (выпуск после 14) | 15-21 «Надёжность и согласованность» | 22-29 «Продвинутый» | 30-38 «Брокеры и экосистема».

МОДЕЛЬ ТЕСТОВ:
- Тест задания = класс TaskNN...Test в отдельном тестовом модуле tasks (интеграционные: Testcontainers + живые Spring-контексты сервисов, иногда 2 экземпляра).
- Теги: @Tag("taskNN") на каждом; один перемещаемый @Tag("current") — у активной задачи; будущие задачи @Disabled.
- Красный тест падает с наводящим сообщением (заглушки кидают UnsupportedOperationException с русским текстом «что реализовать»), а не с NPE.
- Команды: текущее: mvn test -Dgroups=current -pl tasks | выполненные (зелёные): mvn test -Dgroups='!current' -pl tasks | конкретное: mvn test -Dgroups=taskNN -pl tasks | скрипт scripts/run-task.sh N.
- Мета-задача «напиши IT с нуля по описанию» в конце блоков 1, 2, 3 (к задаче 14, 21, 29): отдельный класс TaskNNMetaTest, тег meta, НЕ входит в красный/зелёный цикл, проверяется только по просьбе.
- Подшаг «Ваш тест» в каждом задании: студент сам добавляет 1 ассерцию/сценарий в тест (пометка // YOUR TEST), самопроверка.

ПРАВИЛА ВЕТКИ learn:
- ОСТАВЛЯТЬ: инфраструктуру, compose, REST/DTO, домен, ВСЕ миграции (order-service V1..V7 и миграции других сервисов), конфиги, общие интерфейсы, RabbitConstants/KafkaConstants, EventEnvelope+кодек+события (common), unit-тесты чистой доменной логики.
- ВЫРЕЗАТЬ (в заглушки, компилируемые): Rabbit producer/consumer/topology/retry/DLQ/publisher confirms; Kafka producer/consumer pipeline/DLT/offset-логика; идемпотентность, outbox, saga+компенсации, inbox, correlation; метрики, observability, resilience (RateLimiter, CircuitBreaker), recovery; Streams-топологии, Connect-клиент.
- Модули exactly-once-lab, load-lab, security-lab, analytics-service, connect-lab — скелетировать (компилируются, решения вырезаны под задачи 30-38).
- Тесты main, которые тестируют вырезанную логику, — удалить на learn (в main остаются как эталон).
- Класс, который является решением задачи, -> заглушка с тем же публичным API (или минимальным).

ДОКУМЕНТАЦИЯ (на learn):
- docs/tasks/README.md: таблица: № | название | тест | тег | команда запуска | статус до (красный/skipped) | статус после (зелёный).
- docs/tasks/progress.md: чек-лист 38 задач.
- docs/tasks/taskNN.md на каждую: цель | теория (5-10 мин) | ТЗ | тест (что проверяет) | «Как работает тест» | подсказки (спойлером) | эталонное решение (сниппеты + git show main:<путь>) | самопроверка (логи, curl, rabbitmqctl/kafka-console) | подшаг «Ваш тест».
- Корневой README.md заменить компактным (старый ~450 КБ остаётся в main) с разделом «Как учиться»: checkout learn | mvn test -pl tasks (все) | mvn test -Dgroups=current -pl tasks (текущее) | выполняешь | сравниваешь с git show main / эталоном в taskNN.md | «задание сделано» (шаблон ниже) | следующая.
- В README объяснить: красный = надо решать; skipped = не запущен Docker (docker compose --profile ... up -d или Testcontainers).

ОГРАНИЧЕНИЯ:
- main не трогать.
- Команды (Maven, git push, docker) — только с явного разрешения пользователя.
- Код студента не ревьюить (обратная связь = тесты + самопроверка), проверять только по явному запросу.
- После каждого промта — commit с понятным сообщением (ветка learn, кроме P1/P2 — там свои правила).
- Язык всех артефактов: русский.

ОТЧЁТ в конце каждой сессии: 1) что сделано 2) DoD по пунктам (выполнено/нет) 3) риски и открытые вопросы 4) какой промт следующий.

---

## P1. Аудит и карта (выполняется в main, read-only)

Выполняется на main. Код НЕ менять, команды кроме git status/log/branch — не выполнять.
1. Проверить: git branch (main существует, learn нет), тег reference/v1.0 (есть/нет), чистое рабочее дерево, модули по pom.xml.
2. Прочитать docs/learning-map.md, ЕСЛИ существует (результат предыдущего запуска P1) — продолжить с места остановки.
3. Составить docs/learning-map.md (файл создать, в git НЕ коммитить): таблица по всем 38 задачам с колонками:
   | № | Задача | Решающие классы в main (пути) | Существующие тесты main (пути) | На learn: stub/удалить/оставить | Что проверяет TaskNNTest (1-2 предложения) | Нужен Docker |
   Задачи 30-38 опираться на модули exactly-once-lab, load-lab, security-lab, analytics-service, connect-lab.
   Если один класс решает две задачи — пометить, решить (обычно: раньше идущая задача).
4. Отметить, какие unit-тесты main переживают на learn (не зависят от вырезанного MQ-кода).
DoD: таблица на 38 строк, противоречия пометить, отчёт. Файл не коммитится.

## P2. Ветка и эталон

1. Если тега reference/v1.0 на main нет — создать.
2. git checkout -b learn.
3. Коммит: docs/learning-map.md (из P1) + LEARNING_PROMPTS.md перенести в docs/learning-prompts.md. Сообщение: «learn: база, карта задач».
DoD: тег есть, мы на learn, дерево чистое, оба файла закоммичены в learn (не в main).

## P3. Вырезание RabbitMQ

По карте (docs/learning-map.md): вырезать из main-кода на learn всё, что решает задачи 01-09:
Rabbit publisher/listener/topology (common/rabbit), retry, DLQ (common/dlq — Rabbit-часть), publisher confirms (common/publishing), rabbit-конфиги в сервисах.
-> заглушки с UnsupportedOperationException(«задача NN: ...»), компилируемые. Оставить: RabbitConstants, события, EventEnvelope+кодек, REST/DTO/домен.
Удалить тесты main, которые тестируют вырезанное (не компилируются/не зелёные).
DoD: с разрешения пользователя: mvn -q test-compile зелёный; unit-тесты (mvn test) зелёные; в main-коде learn нет @RabbitListener/RabbitTemplate/RabbitAdmin, кроме заглушек. Commit.

## P4. Вырезание Kafka

По карте: вырезать всё, что решает задачи 10-14 (+ Kafka-части 24-28): Kafka publisher (order/events), KafkaConsumerPipeline+DLT (common/dlq), offset/ack-логика, kafka-конфиги сервисов.
-> заглушки. Оставить: KafkaConstants, events, codec, REST/домен.
DoD: mvn -q test-compile и unit-тесты зелёные; в main-коде нет KafkaTemplate/Consumer/ContainerFactory вне заглушек. Commit.

## P5a. Вырезание согласованности (задачи 15-21)

По карте: вырезать решения задач 15-21: outbox (order/outbox), saga+компенсации, идемпотентность (processed events, idempotency), inbox, correlation (common/observation).
-> заглушки (UnsupportedOperationException «задача NN: ...»). Миграции ВСЕ оставить (таблицы пустые до своих задач).
OrderService/payment-service — упростить до базовой state machine (CREATED->PAID->CONFIRMED / FAILED), без оркестрации/компенсаций.
Удалить тесты main, тестирующие вырезанное.
Работай строго по docs/learning-map.md, лишнее не перечитывай.
DoD: (с разрешения) mvn -q test-compile и unit-тесты зелёные. Commit.

## P5b. Вырезание продвинутого (задачи 22-29)

По карте: вырезать решения задач 22-29: метрики (common/metrics), observability, resilience (RateLimiter, CircuitBreaker), recovery (common/recovery, replay-контроллеры), код lag/backpressure.
-> заглушки. Удалить тесты main, тестирующие вырезанное.
Работай строго по docs/learning-map.md.
DoD: (с разрешения) mvn -q test-compile и unit-тесты зелёные. Commit.

## P5c. Скелетирование lab-модулей (задачи 30-38)

Скелетировать exactly-once-lab, load-lab, security-lab, analytics-service, connect-lab:
оставить pom, структуру пакетов, каркасные классы, вырезать решения: streams-топологии, connect-клиент, lab-сценарии, late/watermark-логику.
Работай строго по docs/learning-map.md.
DoD: (с разрешения) mvn -q test-compile зелёный по всему learn; unit-тесты зелёные. Commit.

## P6. Тестовая инфраструктура

1. Новый тестовый модуль tasks (pom: зависит от common + сервисов, test-scope: Testcontainers, Awaitility, AssertJ).
2. Скопировать/вынести общий DockerCondition и базовые тестовые классы (TestRabbitBroker, TestKafkaBroker, TestPostgres; старт нескольких Spring-контекстов сервисов одновременно — паттерн как в FinalIncidentIntegrationTest main).
3. Скрипт scripts/run-task.sh N (Windows: run-task.ps1 или .cmd) -> mvn test -Dgroups=taskNN -pl tasks.
4. Заглушечный тест Task01...Test НЕ создавать (это P7) — но поставить тривиальный TestInfraTest (зелёный, без Docker) для проверки модуля.
DoD: mvn -q test -pl tasks зелёный; команды из «МОДЕЛЬ ТЕСТОВ» запускаются. Commit.

## P7. Тесты задач 01-09 (Rabbit)

По карте написать Task01..Task09Test в tasks. Требования к каждому:
- интеграционный (Testcontainers RabbitMQ + Postgres + нужные Spring-контексты);
- проверка результата напрямую (AMQP-клиент: очередь/сообщения/ack, SQL) — не через REST-ответ, кроме REST как входа;
- против заглушек тест падает с наводящим сообщением (проверить, что заглушки дают текст, а не NPE);
- @Tag("taskNN"); Task01 — @Tag("current"), активный; Task02..09 — @Disabled + @Tag("taskNN").
DoD: с разрешения пользователя: mvn test -Dgroups=current -pl tasks -> ровно Task01 красный с наводящим сообщением; mvn test -Dgroups='!current' -pl tasks -> зелёные/skipped. Commit.

## P8. Тесты задач 10-14 (Kafka) + мета-14

Task10..14Test: Testcontainers Kafka + Postgres; проверки напрямую (Kafka-клиент: записи в теме/партиции, consumer group, offset, DLT-тема).
@Tag("taskNN"), все @Disabled. Task14MetaTest (тег meta, @Disabled, пустой со схематичным описанием «напиши IT: ...»).
DoD: mvn test -Dgroups='!current' -pl tasks зелёные/skipped (Task01 остаётся red как current); новые тесты компилируются; если разрешить запустить один (например, -Dgroups=task10) — падает с наводящим сообщением. Commit.

## P9. Тесты задач 15-21 + мета-21

Task15..21Test: идемпотентность (дубль события -> одна запись), outbox (транзакция + relay), inbox, saga happy (состояния), компенсация (откат при отказе inventory), concurrency (N параллельных -> без инвентаря<0, без дублей).
Все @Disabled + @Tag. Task21MetaTest (тег meta).
DoD: как P8 (current не меняется — Task01). Commit.

## P10. Тесты задач 22-29 + мета-29

Task22..29Test: versioning (совместимое/несовместимое изменение схемы), correlation (id сквозной в логах/БД), metrics (метрики producer/consumer растут), observability (trace/correlation в ответах), lag (накопить backlog -> consumer догнал), backpressure (prefetch/max.poll -> порядок и перегрузка), recovery (replay DLQ/outbox), FinalIncident (2 payment-инстанса, дубль не применяет дважды).
Все @Disabled + @Tag. Task29MetaTest (тег meta).
DoD: как P8. Commit.

## P11. Тесты задач 30-38

Task30..38Test: idempotent producer (dубль ack, PID), delivery semantics lab (4 режима, crash), rate limiter/circuit breaker (под нагрузкой -> 429/open), load (N ордеров -> lag=0, drain), security (SASL/ACL: чужой ключ -> отказ), TLS/fault-tolerance (RF=3: убить брокер -> без потерь; quorum), Streams agg (счётчики после replay), Streams windows (late -> drop/счётчик), Connect (source/sink, DLQ, pause/resume).
Тесты, требующие compose-профили security/connect/kraft-3 — использовать Testcontainers (мульти-нода Kafka) либо пометить @Disabled + комментарий «только через docker compose --profile security» (ручная лаборатория, самопроверка).
Все @Disabled + @Tag.
DoD: как P8; список ручных (compose) задач в отчёте. Commit.

## P12. Документация

1. docs/tasks/README.md: таблица 38 (№ | название | тест | тег | команда | статус до | статус после) + «Как учиться» + красный/skipped + шаблоны промтов перехода (ниже) + блоки и «выпуск после 14».
2. docs/tasks/progress.md: чек-лист 38.
3. docs/tasks/taskNN.md × 38 по шаблону из «ДОКУМЕНТАЦИЯ» (теория на русском, для новичка, эталонные решения — сниппеты из main + git show main:<путь>).
4. Корневой README.md заменить компактным (старый — в main, не трогать).
DoD: файлы на месте, таблица совпадает с реальными тегами/классами в tasks, README открывает «Как учиться». Commit.

## P13. Финальная приёмка

С разрешения пользователя выполнить и показать вывод:
1) mvn test -Dgroups=current -pl tasks -> ровно 1 красный (Task01).
2) mvn test -Dgroups='!current' -pl tasks -> только зелёные/skipped.
3) mvn -q test-compile (весь проект learn) зелёный.
4) git log learn: история промтов (P3..P12 коммиты), main не затронут (git log main не изменился с момента reference/v1.0).
5) docs/tasks/: 40 файлов (README, progress, 38 задач).
Если что-то из 1-5 не так — исправить в рамках learn и повторить.
Финальный commit: «learn: готово к старту — активна задача 01».
В отчёте: как начать (3 команды) + напомнить шаблон перехода.

---

## ШАБЛОНЫ НА ВРЕМЯ УЧЁБЫ (после P13)

### Переход (после каждого сделанного задания)
[БЛОК КОНТЕКСТА]
Задание N выполнено, тест зелёный (вывод mvn test прилагаю).
1) Включи задачу N+1: снять @Disabled на TaskNN+1Test, перенести @Tag("current") с TaskNT на TaskNN+1Test.
2) Обновить docs/tasks/progress.md.
3) Commit: «task N: done, active N+1».
4) Отчёт: что изменилось, команда для нового задания, 1 абзац — что нового в тесте.
Моё решение не ревьюить, если не попрошу.

### Застыл
[БЛОК КОНТЕКСТА]
Я застрял в задании N: [описание, вывод красного теста, мой код].
Посмотри МОЙ код, скажи, где я не туда идо и почему тест красный. Решение не писать полностью — только подсказку.
