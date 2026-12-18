# Прогресс (38 задач)

**Статус: готово к старту** (P13 — финальная приёмка пройдена: test-compile
зелёный, `!current` — только зелёные/skipped, `main` = `reference/v1.0`
не изменён, 38/38 тестов созданы, 40 файлов документации).

Чек-лист. Отмечай ✅ по мере выполнения. Текущая активная задача — `@Tag("current")`
(сейчас задача 01).

## Блок 01–14: База (выпуск после 14)

- [ ] **01** — Первое сообщение (RabbitMQ) (тег `task01`)
- [ ] **02** — Routing: direct / topic / fanout (тег `task02`)
- [ ] **03** — Платёжный поток (полный Rabbit E2E) (тег `task03`)
- [ ] **04** — Manual ACK (тег `task04`)
- [ ] **05** — Prefetch (ограничение in-flight) (тег `task05`)
- [ ] **06** — Retry с backoff (retry-очереди) (тег `task06`)
- [ ] **07** — Dead-letter queue (DLQ) (тег `task07`)
- [ ] **08** — Publisher Confirms (тег `task08`)
- [ ] **09** — Poison-сообщения (тег `task09`)
- [ ] **10** — Первое сообщение (Kafka) (тег `task10`)
- [ ] **11** — Партиции и key (тег `task11`)
- [ ] **12** — Consumer groups (тег `task12`)
- [ ] **13** — Offsets и manual commit (тег `task13`)
- [ ] **14** — Retry и DLT в Kafka (тег `task14`)

## Блок 15–21: Надёжность и согласованность

- [ ] **15** — Идемпотентный consumer (маркер eventId) (тег `task15`)
- [ ] **16** — Business-идемпотентность (UNIQUE в БД) (тег `task16`)
- [ ] **17** — Transactional outbox (тег `task17`)
- [ ] **18** — Inbox (маркер saga-событий) (тег `task18`)
- [ ] **19** — Saga: happy path (тег `task19`)
- [ ] **20** — Saga: компенсация (тег `task20`)
- [ ] **21** — Конкуренция (гонки и @Version) (тег `task21`)

## Блок 22–29: Продвинутый

- [ ] **22** — Версионирование событий (Event Versioning) (тег `task22`)
- [ ] **23** — CorrelationId (сквозной трейсинг) (тег `task23`)
- [ ] **24** — Метрики (Prometheus) (тег `task24`)
- [ ] **25** — Observability (E2E-latency + process.time) (тег `task25`)
- [ ] **26** — Consumer lag (тег `task26`)
- [ ] **27** — Backpressure (тег `task27`)
- [ ] **28** — Recovery (DLT replay, Outbox replay, Recovery endpoint) (тег `task28`)
- [ ] **29** — Финальный учебный инцидент (тег `task29`)

## Блок 30–38: Брокеры и экосистема

- [ ] **30** — Idempotent producer + transactional outbox (тег `task30`)
- [ ] **31** — Delivery Semantics Lab (4 режима × crash) (тег `task31`)
- [ ] **32** — Rate Limiter + Circuit Breaker (тег `task32`)
- [ ] **33** — Load (N ордеров -> lag=0, drain) (тег `task33`)
- [ ] **34** — Security: Auth (SASL/ACL + vhost/permissions) (тег `task34`)
- [ ] **35** — Security: TLS + Fault Tolerance (RF=3, quorum) (тег `task35`)
- [ ] **36** — Kafka Streams: агрегация (stateful) (тег `task36`)
- [ ] **37** — Kafka Streams: окна (tumbling) + late (тег `task37`)
- [ ] **38** — Kafka Connect (source/sink, DLQ, pause/resume) (тег `task38`)

> Формат отметки: `- [x] **NN** — <название> (done <дата>)`.
