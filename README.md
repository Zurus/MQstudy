# mq-study — учебный проект: брокеры сообщений на Java

Постепенное освоение **RabbitMQ** и **Apache Kafka** на практике:
producer/consumer, очереди и exchange, ack/retry/DLQ, outbox,
partitions/keys/consumer groups, идемпотентность, saga, наблюдаемость.

## Дорожная карта этапов

| Этап | Тема | Статус |
|---|---|---|
| 0 | ТЗ, план, доменная модель, события, REST API, план тестов | ✅ (согласован в переписке) |
| 1 | HTTP-фундамент: order-service + payment-service, PostgreSQL, JPA, Flyway | ✅ |
| 2 | RabbitMQ: producer/consumer, exchange, queue, binding, manual ack | ✅ |
| 3 | RabbitMQ: надёжность — manual ack, retry с backoff, DLQ, publisher confirms | ✅ |
| 4 | RabbitMQ: routing — direct, topic, fanout (платежи — direct, доменные события — topic, аудит — fanout) | ✅ |
| **5** | **Apache Kafka: topics, partitions, key=orderId, consumer groups, manual offsets, DLT (профиль `kafka`, параллельно с RabbitMQ)** | ✅ |
| **6** | **Идемпотентность в БД: маркер eventId (маркер + бизнес-операция в одной транзакции), три уровня защиты (consumer / business / DB-unique)** | ✅ |
| **7** | **Transactional outbox (Kafka-режим: событие пишется в outbox в той же транзакции, что и заказ; relay публикует из outbox в Kafka, retry + backoff + FAILED)** | ✅ |
| **8** | **Saga с компенсациями (choreography на Kafka: order + payment + inventory, заказ CONFIRMED / компенсация до CANCELLED) + 8B — конкурентная обработка и идемпотентность + 8C — poison messages, DLQ и безопасный replay + 8D — контракт и версионирование событий + 8E — backpressure, конкурентность и нагрузочное тестирование + 8F — recovery, replay и восстановление после сбоев (Kafka/PostgreSQL/процессы)** | ✅ |
| **9** | **Наблюдаемость: Micrometer-метрики (sent/received/processed/errors/retries/DLQ/processing time/lag/queue depth), correlationId (HTTP→RabbitMQ→Kafka→логи), Prometheus + Grafana (профиль `observability`)** | ✅ |
| **10** | **Финальный учебный инцидент: большой поток → замедление payment-service → рост Kafka lag → падение инстанса + rebalance → повторные доставки → poison message → DLT → восстановление. Деньги не теряются, дублей платежей нет, поток не блокируется; post-mortem и runbook** | ✅ |
| **11** | **Финализация: аудит и доработка кода/тестов/документации, Docker Compose, финальная проверка (полная сборка, полный список тестов, архитектура, концепты)** | ✅ **завершён** |
| **12** | **Контракты событий: JSON Schema + локальный Schema Registry (аналог Confluent Schema Registry), валидация на producer'е и consumer'е, backward-совместимая эволюция (опциональное поле, новое значение enum, новая версия), несовместимые изменения — reject/DLT, контрактные тесты** | ✅ **завершён** |
| **13** | **Exactly-once semantics и идемпотентный producer: idempotent producer (retry + дедупликация на брокере), transactional outbox (события агрегата — одна Kafka-транзакция), read_committed consumer, лаборатория delivery semantics (at-most-once / at-least-once / effectively-once / EOS in Kafka Streams), почему exactly-once не отменяет бизнес-идемпотентность** | ✅ **завершён** |
| **14** | **Производительность, масштабирование, backpressure и защита зависимостей: нагрузочные сценарии 1 000/10 000 заказов, медленный consumer, несколько consumer'ов и партиций; метрики throughput/e2e latency/lag/DB pool; rate limiting (token bucket) + circuit breaker (fail fast, half-open probe) против retry-лавины; load-lab (6 сценариев) и E2E-тест 1000 заказов; почему больше партиций не всегда лучше, как не перегрузить БД** | ✅ **завершён** |
| **15** | **Безопасность и отказоустойчивость брокеров: аутентификация (per-service пользователи, SASL/PLAIN), авторизация (Kafka ACL, RabbitMQ vhost + минимальные permissions), шифрование (TLS: SASL_SSL / AMQPS, анонимный доступ запрещён); 3 брокера Kafka (RF=3, min.insync.replicas=2, acks=all), RabbitMQ quorum queue (репликация + publisher confirms + поведение при потере узла); security-lab (IT + standalone-сценарии) и compose-профиль security** | ✅ **завершён** |
| **16** | **Kafka Streams: stateful-обработка (analytics-service): topology (source → parse → stateful-агрегаты → sink), RocksDB state stores + changelog-топики (KIP-217), оконная агрегация + per-product watermark (late → analytics.late), exactly-once (EOS v2), replay и восстановление state; метрики (input/output rate, late, e2e latency, size state, commit interval); когда Streams не нужен** | ✅ **завершён** |
| **17** | **Kafka Connect (connect-lab): worker и REST API (управление без kafka-connect-зависимостей), source file→topic (FileStreamSource, {schema,data}-диалект, file-offsets), sink topic→Postgres (JdbcSink, DDL из schema, upsert по key), at-least-once + idempotent upsert = effectively-once (reset offsets через KIP-106), poison record → task FAILED (tolerance=none) и DLQ (errors.tolerance=all, connect-error-* заголовки), pause/resume без потерь, внутренние топики connect-offsets/configs/status, метрики и lag; compose-профиль connect и IT на Testcontainers (worker — тот же vanilla-образ, CMD kafka-connect.sh)** | ✅ **завершён** |

Каждый этап — git-тег `stage-N`, независимо запускаемый, с зелёными тестами.

## Стек

Java 17, Spring Boot 3.3, Maven (multi-module), PostgreSQL 16, **RabbitMQ 3.13
(management UI)**, **Apache Kafka 3.7 (KRaft, без ZooKeeper)**, Docker Compose,
JUnit 5, Testcontainers.

## Архитектура (этап 2 — асинхронная интеграция через RabbitMQ; надёжность — в разделе «Этап 3»; routing — в разделе «Этап 4»)

```
 ┌─────────┐  POST /api/orders            ┌─────────────────────────────────────┐
 │ client  │ ───────────────────────────► │ order-service                       │
 │ (curl)  │ ◄─────────────────────────── │   :8080                             │
 └─────────┘  201 CREATED (сразу!)        │                                     │
                                          │  1) ORDER CREATED (PostgreSQL)      │
                                          │  2) publish OrderCreated            │
                                          │     (producer, JSON)                │
                                          │                                     │
                                          │        5) handle PaymentCompleted   │
                                          │        (consumer, manual ack)       │
                                          │  6) ORDER → PAID (PostgreSQL)       │
                                          └──────┬──────────────────────▲───────┘
                                                 │ 2)                   │ 4)
                                                 ▼                      │
                                          ┌─────────────────────────────────────────┐
                                          │ RabbitMQ  (5672, UI 15672)              │
                                          │                                         │
                                          │  orders.exchange (topic)                │
                                          │    ├─ "order.created"     → queue       │
                                          │    │   payments.order-created           │
                                          │    └─ "payment.completed" → queue       │
                                          │        orders.payment-completed         │
                                          └─────────────────────────────────────────┘
                                                 ▲ 2)                   │ 3) consume
                                                 │                      ▼
                                          ┌──────┴───────────────────────────────┐
                                          │ payment-service  :8081               │
                                          │  3) PAYMENT PENDING → COMPLETED      │
                                          │     (PostgreSQL, имитация шлюза)     │
                                          │  4) publish PaymentCompleted (JSON)  │
                                          └──────────────────────────────────────┘
```

**Путь сообщения (создание заказа):**

1. `POST /api/orders` → order-service сохраняет заказ `CREATED` и **сразу
   возвращает 201** (клиент больше не ждёт оплату).
2. order-service публикует событие `OrderCreated` (JSON) в exchange
   `orders.exchange` с routing key `order.created`.
3. По binding сообщение попадает в очередь `payments.order-created`;
   payment-service получает его, логирует
   (`eventId`, `orderId`, `correlationId`), создаёт платёж `PENDING`,
   имитирует обработку шлюзом → `COMPLETED` и **только потом** отправляет
   `basicAck` (manual acknowledgement).
4. payment-service публикует `PaymentCompleted` в тот же exchange
   (routing key `payment.completed`) → очередь `orders.payment-completed`.
5. order-service получает событие, логирует, переводит заказ `CREATED → PAID`
   и отправляет `basicAck`.

`correlationId` (заголовок `X-Correlation-Id` запроса или сгенерированный UUID)
переходит из события в событие — по нему видно весь путь сценария в логах.

### RabbitMQ с нуля: ключевые понятия (что где в этом проекте)

| Понятие | Что это | Где в проекте |
|---|---|---|
| **Producer** | Тот, кто публикует сообщение (не в конкретную очередь, а в exchange) | order-service → `OrderCreated`; payment-service → `PaymentCompleted` |
| **Exchange** | «Разветвитель»: получает сообщения и по routing key развозит их по связанным очередям. Тип `topic` — routing key может содержать точки (`order.created`), поддерживаются шаблоны | `orders.exchange` (topic, durable) — общий для обоих сервисов |
| **Queue** | «Почтовый ящик»: сообщения ждут здесь, пока их не заберёт потребитель | `payments.order-created`, `orders.payment-completed` |
| **Binding** | Правило связи «очередь ↔ exchange + routing key»: в эту очередь попадают сообщения с таким routing key | `order.created → payments.order-created`, `payment.completed → orders.payment-completed` |
| **Routing key** | Метка сообщения, по которой exchange решает, в какие очереди его разослать | `order.created`, `payment.completed` |
| **Consumer** | Тот, кто читает сообщения из очереди и обрабатывает их | payment-service слушает `payments.order-created`; order-service слушает `orders.payment-completed` |
| **Manual ack** | Потребитель сам решает, когда сообщение «обработано»: `channel.basicAck(deliveryTag)` — только после успешной работы. Без ack (или при ошибке) брокер передоставит сообщение | `@RabbitListener(ackMode = "MANUAL")` + `Channel` в параметрах; ack в конце метода |

Упрощение этапа 2: **оба сервиса объявляют всю общую топологию**
(exchange + обе очереди + оба binding) — идентичные объявления не конфликтуют,
и очередь существует, даже если «чужой» сервис не запущен (событие тогда
просто ждёт в очереди). Кто и что объявляет «правильно» — обсудим на этапе с Kafka.

### События (JSON-контракт, общий модуль `common`)

```json
// OrderCreated  (routing key: order.created)
{ "eventId": "uuid", "orderId": "uuid", "customerId": "customer-1",
  "amount": 250.00, "occurredAt": "2025-01-01T12:00:00Z", "correlationId": "..." }

// PaymentCompleted  (routing key: payment.completed)
{ "eventId": "uuid", "paymentId": "uuid", "orderId": "uuid",
  "amount": 250.00, "occurredAt": "2025-01-01T12:00:01Z", "correlationId": "..." }
```

Сериализация — `Jackson2JsonMessageConverter` (стандартный ObjectMapper Spring Boot):
`BigDecimal` → число, `Instant` → ISO-8601, в заголовке сообщения — `__TypeId__`.

## Этап 3: надёжность — manual ack, retry, DLQ, publisher confirms

В этапе 2 сбой consumer'а означал бесконечный цикл «падение → redelivery», а
«опубликовал» не гарантировало «брокер сохранил». В этапе 3:

- consumer работает с **manual acknowledgement** и явно решает: ack / retry / DLQ;
- **retry** ограничен (по умолчанию 3 раза) с **exponential backoff** (1s, 2s, 4s)
  через отдельные retry-очереди и per-message TTL;
- после исчерпания retry (или при non-retryable ошибке) сообщение уходит в
  **dead-letter queue**, где логируется и разбирается вручную;
- publisher работает с **publisher confirms**: публикация успешна только после
  подтверждения брокера, иначе событие НЕ считается доставленным.

### Manual ack и его примитивы

**Manual ack** — consumer сам сообщает брокеру, когда сообщение обработано.
Пока этого не произошло, сообщение «в полёте» (delivered, не подтверждено):

| AMQP-команда | Смысл в проекте | Когда используем |
|---|---|---|
| `channel.basicAck(deliveryTag, false)` | «обработано успешно — можно удалить» | Только после полного успеха обработки (включая публикацию исходящего события с подтверждением брокера) |
| `channel.basicNack(deliveryTag, false, requeue=false)` | «обработать не могу — не возвращай в очередь» | Non-retryable ошибка, poison-сообщение, исчерпанные retry. Сообщение уходит в DLX очереди (настроен `x-dead-letter-exchange`) |
| `basicNack(..., requeue=true)` / `basicReject(..., true)` | «верни сообщение в очередь» | **Не используется в проекте для retry** — см. «requeue» ниже |

**requeue (requeue=true)** — брокер кладёт сообщение обратно в ту же очередь и
почти сразу передоставляет. Наивный «retry через requeue» без задержки — это
**горячий цикл**: при сбое шлюза consumer крутит сообщения по кругу каждую
секунду, нагружая CPU и брокер. Поэтому для retry с задержкой в проекте
используются отдельные **retry-очереди** (а вот внутри брокера requeue работает
автоматически и правильно: когда соединение consumer'а обрывается до ack,
unacked-сообщения сами возвращаются в очередь и передоставляются — так работает
redelivery).

**Retry (как реализован)** — отдельная retry-очередь + per-message TTL
(exponential backoff). Счётчик попыток — заголовок `x-retry-count`:

1. Consumer ловит transient-ошибку и публикует **копию** сообщения в
   retry-очередь (через основной exchange, routing key `….retry`) с заголовками
   `x-retry-count = предыдущий + 1` и `expiration = backoff` (1s, 2s, 4s, …),
   затем `basicAck` оригинала. Оригинала в основной очереди больше нет —
   дублей доставок не будет.
2. Когда TTL истекает, брокер сам «выдавливает» (dead-letter'ит) сообщение из
   retry-очереди: у неё `x-dead-letter-exchange = orders.exchange` и исходный
   routing key — сообщение возвращается в основную очередь.
3. Шаги 1–2 повторяются до успеха либо до `x-retry-count = max-retries`.
4. На последней попытке consumer делает `basicNack(requeue=false)` → DLQ.

Почему копия, а не requeue: у requeue нет задержки (был бы горячий цикл), а копия
даёт точный контроль задержки (per-message TTL) и подсчёт попыток (заголовок).

**DLX / DLQ (dead-letter exchange / queue)** — «кладбище» сообщений, которые
очереди не нужны. Основные очереди объявлены с
`x-dead-letter-exchange = orders.exchange.dlx` (и своим
`x-dead-letter-routing-key`), DLX роутит их в `orders.dlq`. Сообщение становится
dead-letter, если:

- его отклонили с `requeue=false` (`basicNack` — non-retryable ошибка, poison,
  исчерпанные retry);
- истёк его TTL (на этом работает весь retry-механизм);
- очередь переполнилась (`x-max-length` — в проекте не используется).

Брокер добавляет к dead-letter заголовок `x-death` (причина смерти, исходная
очередь/exchange/routing key). `DeadLetterListener` (order-service) читает
`orders.dlq`, **логирует** сообщение (уровень ERROR, с `x-death`,
`x-retry-count`, `eventId`, `orderId`, `correlationId`) и ack'ит. На этом этапе
DLQ разбирается вручную: человек либо републикует исправленное событие,
либо отбрасывает. Автоматическая обработка DLQ — не цель этапа 3.

**Publisher confirms** — гарантия от брокера, что опубликованное сообщение
принято (confirm select mode протокола AMQP). Канал в confirm-режиме назначает
каждому `basicPublish` порядковый номер (sequence number); после того как брокер
действительно принял сообщение (пробросил в exchange, для persistent — сохранил
на диск), он шлёт ack (принял) или nack (отклонил). Публикация считается
успешной **только после ack**.

`ConfirmingPublisher` (модуль `common`) работает на «сыром» AMQP:

```java
channel.confirmSelect();                          // включаем confirm-режим
long seq = channel.getNextPublishSeqNo();         // номер, который подтвердят
channel.basicPublish(exchange, routingKey, props, body);
channel.waitForConfirms(timeout);                 // ждём ack; nack/timeout -> EventPublishException
```

Nack, таймаут ожидания подтверждения (`app.mq.confirm-timeout: 5s`) или
недоступный брокер → `EventPublishException`: событие **НЕ считается
доставленным**, вызывающий код логирует сбой и явно ошибается (в order-service:
REST-запрос получает 500, заказ остаётся `CREATED` в БД). «Молчаливой» потери
события нет. Атомарность «запись в БД + публикация» придёт с transactional
outbox (этап 4).

### Топология (этап 3)

```
 orders.exchange (topic, durable)
 ├── "order.created"           → payments.order-created         consumer: payment-service
 ├── "payment.completed"       → orders.payment-completed       consumer: order-service
 ├── "order.created.retry"     → payments.order-created.retry   consumer нет; TTL → назад в exchange
 └── "payment.completed.retry" → orders.payment-completed.retry consumer нет; TTL → назад в exchange

 Основные очереди: x-dead-letter-exchange = orders.exchange.dlx
 Retry-очереди:    x-dead-letter-exchange = orders.exchange (после TTL — в основную очередь)

 orders.exchange.dlx (topic, durable)
 ├── "order.created.dlq"       ┐
 └── "payment.completed.dlq"   ┴──→ orders.dlq   consumer: DeadLetterListener (лог + ack)
```

Все очереди и exchange'и — **durable**, все события — **persistent**
(`MessageDeliveryMode.PERSISTENT`): сообщения переживут и рестарт брокера, и
рестарт приложения (в этапе 2 события были транзитными).

### Куда идёт сообщение (таблица ошибок)

| Что произошло в consumer'е | Действие consumer'а | Куда уходит сообщение |
|---|---|---|
| Успех (включая успешную публикацию исходящего события) | `basicAck` | удалено (обработано) |
| `TransientException` (шлюз временно down), `DataAccessException` (БД), `EventPublishException` (своё событие не подтверждено) — попытки остались | копия в retry-очередь (`x-retry-count+1`, TTL `base·2^attempt`), оригинал — `basicAck` | retry-очередь → после TTL обратно в основную очередь |
| то же, но `x-retry-count = max-retries` (по умолчанию 3) | `basicNack(requeue=false)` | DLX → `orders.dlq` (с `x-retry-count=3` и `x-death`) |
| `NonRetryableException` (шлюз отклонил платёж) | сразу `basicNack(requeue=false)` | `orders.dlq` (без retry) |
| poison-сообщение (тело не читается как JSON) | сразу `basicNack(requeue=false)`, без вызова сервиса | `orders.dlq` |
| любое другое исключение (неожиданный баг) | `basicNack(requeue=false)` | `orders.dlq` |
| брокер не подтвердил публикацию (producer) | — | заказ остаётся `CREATED`, API — 500; события нет в очереди и оно НЕ считается доставленным |

### Retry по шагам (по умолчанию `max-retries=3`, `backoff-base=1s`)

```
t≈0s  попытка 0 (первая доставка): transient-ошибка
      → копия с x-retry-count=1, TTL=1s в payments.order-created.retry
t≈1s  попытка 1 (вернулась из retry-очереди): transient-ошибка
      → копия с x-retry-count=2, TTL=2s
t≈3s  попытка 2: transient-ошибка
      → копия с x-retry-count=3, TTL=4s
t≈7s  попытка 3: x-retry-count=3 = max-retries
      → basicNack(requeue=false) → orders.dlq
        (x-death: reason=cancelled, queue=payments.order-created)
```

Итого до ~7 секунд + время обработки. Состояние БД на это время: платёж
`PENDING` (сохраняется ДО вызова шлюза — повторная доставка найдёт его и
переработает, а не создаст дубль), заказ `CREATED`.

### Иерархия ошибок (модуль `common`)

```
RuntimeException
├── TransientException      — временный сбой, может пройти сам.
│                             Пример: платёжный шлюз временно недоступен
│                             (fail-all у симулятора). Ошибки БД Spring оборачивает
│                             в DataAccessException — consumer тоже считает их
│                             transient (retry).
├── NonRetryableException   — перманентная бизнес/данные-ошибка, повтор
│                             бессмыслен. Пример: шлюз отклонил платёж
│                             (insufficient funds — decline-all у симулятора).
│   └── PoisonMessageException — тело сообщения вообще не читается (битый JSON):
│                             повторная доставка ничего не изменит.
└── EventPublishException   — producer-сторона: брокер не подтвердил публикацию
                              (nack / таймаут / брокер недоступен). На стороне
                              consumer'а тоже считается transient: обработка не
                              завершена (своё исходящее событие не доставлено) → retry.
```

### Сценарии сбоев (что происходит в каждом)

**1. Consumer упал до ack (до `basicAck`).**
Сообщение остаётся unacked. Когда соединение обрывается, брокер автоматически
возвращает unacked-сообщение в очередь (это и есть requeue на уровне брокера)
и передоставляет его. Redelivery не ломает состояние — обработка
идемпотентна на уровне приложения:

- платёж уже `COMPLETED` → повторный `OrderCreated` игнорируется (нет дубля
  платежа и нет второго `PaymentCompleted`);
- платёж `FAILED` → игнорируется (шлюз уже отклонил);
- платёж `PENDING` → повторная обработка (раньше была transient-ошибка);
- платежа нет → создаётся новый `PENDING`.

Идемпотентность на уровне БД (unique-ключ по `eventId`) — этап 4.

**2. Исключение в consumer'е.**
Обрабатывается по таблице ошибок: transient → retry-очередь; non-retryable / poison /
неожиданное → сразу DLQ. Во всех случаях сообщение явно ack-ится или nack-ится
— «висеть в полёте» вечно оно не может.

**3. Redelivery (после падения или после retry).**
То же, что в сценарии 1: идемпотентная обработка по статусу платежа
(PENDING/COMPLETED/FAILED). Проверено тестами: `PaymentServiceTest`
(дубль при COMPLETED/FAILED/PENDING) и E2E
`createOrder_whenGatewayTransientlyDown_shouldRetryAndSucceedWithoutDuplicates`
(после нескольких доставок ровно одна запись платежа).

**4. Retry исчерпаны.**
После `max-retries` попыток сообщение уходит в `orders.dlq` с заголовками
`x-retry-count=3` и `x-death`. `DeadLetterListener` логирует его (ERROR, «DLQ:
dead letter in orders.dlq: …»). Платёж остаётся `PENDING`, заказ `CREATED` —
человек смотрит лог, ищет причину и вручную републикует (исправленное)
событие или отбрасывает. Интеграционный тест:
`ReliabilityIntegrationTest.transientError_exhaustsRetries_messageGoesToDlqWithRetryCount3`.

**5. Падение публикации (брокер down).**
`ConfirmingPublisher` не получает подтверждение (таймаут / сбой соединения) →
`EventPublishException`. В order-service: заказ **сохраняется** в БД
(`CREATED`), но API возвращает **500** с ProblemDetail («…не подтверждено
брокером»). Событие НЕ считается доставленным, молчаливо не теряется и в
очередь не попадает — клиент знает о сбое и может повторить запрос.
Нюанс: повтор `POST /api/orders` создаст **новый** заказ (нет идемпотентного
ключа) — устраним на этапе 4 (outbox + идемпотентность).
Интеграционный тест: `PublisherFailureIntegrationTest`.

### Как сымитировать сбой платёжного шлюза

Два режима симулятора payment-service (детерминированная симуляция сбоев,
аналог chaos-инженерии):

| Endpoint | Режим | Что бросает | Что происходит |
|---|---|---|---|
| `POST` / `DELETE http://localhost:8081/internal/simulator/fail-all` | шлюз временно недоступен | `TransientException` | retry с backoff (1s/2s/4s): после восстановления — успех; без восстановления — DLQ |
| `POST` / `DELETE http://localhost:8081/internal/simulator/decline-all` | шлюз отклоняет всё | `NonRetryableException` | платёж `FAILED`, сообщение сразу в DLQ (без retry) |

### Проверка руками (validation-команды)

```bash
# --- 0. инфраструктура и сервисы подняты (см. «Запуск») ---

# --- 1. happy path: заказ → PAID, основные очереди пусты ---
curl -s -X POST http://localhost:8080/api/orders \
  -H 'Content-Type: application/json' \
  -H 'X-Correlation-Id: check-1' \
  -d '{"customerId": "customer-1", "amount": 250.00}'
sleep 3
curl -s http://localhost:8080/api/orders/<ORDER_ID>     # status: PAID
docker exec mq-study-rabbitmq rabbitmqctl list_queues name messages
#   основные очереди и retry: 0 сообщений

# --- 2. retry: шлюз down, заказ, шлюз чиним через 2s ---
curl -s -X POST http://localhost:8081/internal/simulator/fail-all
curl -s -X POST http://localhost:8080/api/orders \
  -H 'Content-Type: application/json' \
  -d '{"customerId": "customer-retry", "amount": 10.00}'
sleep 2
curl -s -X DELETE http://localhost:8081/internal/simulator/fail-all
# сообщение "прыгает": retry-очередь (TTL 1s) → обратно → retry (TTL 2s) → PAID
curl -s http://localhost:8080/api/orders/<ORDER_ID>     # status: PAID
# в paymentdb ровно ОДНА запись платежа (повторы идемпотентны)

# --- 2a. retry без восстановления: через ~7s сообщение в DLQ ---
curl -s -X POST http://localhost:8081/internal/simulator/fail-all
curl -s -X POST http://localhost:8080/api/orders \
  -H 'Content-Type: application/json' \
  -d '{"customerId": "customer-exhaust", "amount": 20.00}'
sleep 10   # доставки: 0s, 1s, 3s, 7s
# лог order-service: ERROR DLQ: dead letter in orders.dlq: reason=cancelled, …
curl -s -X DELETE http://localhost:8081/internal/simulator/fail-all
docker exec mq-study-rabbitmq rabbitmqctl list_queues name messages
#   orders.dlq: +1 (платёж PENDING, заказ CREATED)
# посмотреть мёртвое сообщение (не удаляя его):
docker exec mq-study-rabbitmq rabbitmqctl get orders.dlq -q --requeue
#   тело: OrderCreated; заголовки: x-retry-count=3, x-death=[{queue=payments.order-created, …}]

# --- 3. non-retryable: шлюз отклоняет → сразу DLQ ---
curl -s -X POST http://localhost:8081/internal/simulator/decline-all
curl -s -X POST http://localhost:8080/api/orders \
  -H 'Content-Type: application/json' \
  -d '{"customerId": "customer-declined", "amount": 30.00}'
docker exec mq-study-rabbitmq rabbitmqctl list_queues name messages
#   orders.dlq: +1 (без retry), у сообщения НЕТ x-retry-count
curl -s -X DELETE http://localhost:8081/internal/simulator/decline-all
# платёж FAILED, заказ CREATED (события PaymentFailed в этапе 3 нет — ограничение)

# --- 4. publisher confirms: остановить брокер → 500, заказ в БД, потеря не молчаливая ---
docker compose stop rabbitmq
curl -s -X POST http://localhost:8080/api/orders \
  -H 'Content-Type: application/json' \
  -d '{"customerId": "customer-no-broker", "amount": 40.00}'
#   500 ProblemDetail: «…event was not confirmed by the broker»
curl -s http://localhost:8080/api/orders     # заказ есть: CREATED
docker compose --profile rabbitmq start rabbitmq
# лог order-service: ERROR … OrderCreated … not confirmed / broker недоступен

# --- 5. Management UI: http://localhost:15672 (app/app) ---
# Exchanges: orders.exchange (topic) + orders.exchange.dlx (topic);
# Queues: основные (2), retry (2), orders.dlq;
# Queues → orders.dlq → Get messages (requeue): JSON мёртвых событий +
# заголовки x-death / x-retry-count.
```

### Ограничения этапа 3 (что осознанно НЕ сделано — будет позже)

1. **Нет transactional outbox**: «запись заказа в БД» и «публикация события» —
   по-прежнему две независимые операции. Confirms сделали сбой публикации
   видимым (500), но заказ без события остаётся — outbox на этапе 4.
2. **Нет идемпотентного ключа** в `createOrder`: повтор клиентом 500-запроса
   создаст новый заказ (этап 4).
3. **Идемпотентность — только на уровне приложения** (статусы платежа
   PENDING/COMPLETED/FAILED); unique-ограничения по `eventId` в БД — этап 4.
4. **DLQ только логируется**: автоматической обработки/алертинга нет (этапы 4/8).
5. **Сбой платежа «не слышно»**: `PaymentFailed`-события нет, заказ после
   отклонения остаётся `CREATED` навсегда (этап 4).
6. **Соединение на каждую публикацию** в `ConfirmingPublisher` (без пулинга) —
   осознанное упрощение для наглядности и мокабельности.

(Напоминание, почему ушли от HTTP этапа 1: синхронная блокировка потоков,
требование доступности payment-service в момент заказа, отсутствие retry
и журнала событий — см. git-историю README. Ограничения этапа 2 — publisher
confirms, retry/DLQ, persistent-сообщения — закрыты этим этапом.)

## Структура репозитория

```
mq-study/
├── pom.xml                  # parent (Spring Boot 3.3, Testcontainers BOM)
├── docker-compose.yml       # профили: postgres, rabbitmq, kafka (apache/kafka KRaft),
│                            #   observability, security (этап 15: 3×Kafka + 3×RabbitMQ)
├── scripts/                 # операторские сценарии (этапы 8E/10)
│   ├── load-test.sh         #   нагрузочный сценарий (backpressure, 8E)
│   └── incident.sh          #   финальный учебный инцидент (10)
├── docs/                    # post-mortem и схемы
│   ├── POSTMORTEM-template.md    # шаблон post-mortem (10)
│   ├── POSTMORTEM-stage10.md     # заполненный пример (10)
│   ├── RUNBOOK-8F.md             # runbook восстановления (8F)
│   └── stage9-flow.mmd           # mermaid-схема потока (9)
├── infra/
│   ├── postgres/init.sql    # создаёт paymentdb/inventorydb/auditdb (orderdb — через POSTGRES_DB)
│   ├── kafka/kafka-view.sh  # «простой UI» Kafka: topics/partitions/offsets/groups/tail/send
│   ├── observability/       # Этап 9: prometheus.yml (scrape /actuator/prometheus всех сервисов)
│   │                        #   + grafana/ (provisioning datasource + dashboard mq-observability)
│   └── security/            # Этап 15: certs/ (generate-certificates.sh → ca/server.p12/truststore.p12),
│                            #   kafka/ (init-kafka.sh: топики RF=3 + ACL; client-producer.properties),
│                            #   rabbitmq/ (rabbitmq-secure.conf: AMQP только по TLS;
│                            #             cluster-rabbit.sh, init-rabbit.sh: vhost'ы, per-service
│                            #             пользователи, минимальные permissions, quorum queue)
├── common/                  # общие контракты и инфраструктура сообщений:
│   └── src/.../common/
│       ├── (root)           #   события (OrderCreated/PaymentCompleted/OrderPaid/OrderCancelled/
│       │                    #   InventoryReserved/InventoryFailed/OrderConfirmed/OrderFailed/
│       │                    #   PaymentRefunded), EventContracts (заголовки/версии) и
│       │                    #   EventEnvelope + Codec (версионирование событий, этап 8D),
│       │                    #   RabbitConstants, KafkaConstants (топики/группы/DLT-заголовки),
│       │                    #   MqProperties (retry, confirms, DLT, consumer, metrics),
│       │                    #   DTO ручных платежей
│       ├── errors/          #   иерархия ошибок: TransientException,
│       │                    #   NonRetryableException (+ PoisonMessageException),
│       │                    #   EventPublishException
│       ├── publishing/      #   ConfirmingPublisher (publisher confirms, сырой AMQP)
│       ├── rabbit/          #   RabbitTopology — общие объявления топологии (этап 4)
│       ├── dlq/             #   Этапы 8C/8F: KafkaConsumerPipeline (bounded retry + DLT,
│       │                    #   общий для всех Kafka-консумеров), DlqReasons, EventValidation,
│       │                    #   DlqReplayer (list/replay/size), DlqReplayController
│       │                    #   (GET/POST /internal/dlq/**), DlqMetrics
│       ├── metrics/         #   Этапы 8E/9/10: ConsumerMetrics, ProducerMetrics, KafkaLagSampler,
│       │                    #   RabbitConsumerSampler, RecoveryMetrics, SagaMetrics
│       ├── observation/     #   Этап 9: CorrelationIdFilter (HTTP), CorrelationContext (MDC)
│       └── recovery/        #   Этап 8F: RecoveryStatusProvider + RecoveryController
│                            #   (GET /internal/recovery — сводка по всем компонентам)
├── order-service/           # :8080 — заказы
│   └── src/.../order/
│       ├── api/             # controller, DTO, ProblemDetail, GlobalExceptionHandler,
│       │                    #   ConsumerFaultSimulatorController (этап 6: сбой до/после маркера),
│       │                    #   OutboxFaultSimulatorController (этап 7: сбой вокруг outbox/relay),
│       │                    #   IncidentSimulatorController (этап 10: POST /internal/incident/poison)
│       ├── domain/          # Order, OrderStatus, ProcessedPaymentEvent (маркер eventId, этап 6),
│       │                    #   ProcessedSagaEvent (маркер + reason, этапы 8/10)
│       ├── persistence/     # JPA repository (+ ProcessedPaymentEventRepository, этап 6;
│       │                    #   + OutboxEntryRepository, этап 7; + ProcessedSagaEventRepository, этап 8)
│       ├── simulator/       # ConsumerFaultSimulator (этап 6) + OutboxFaultSimulator (этап 7: one-shot «краш»
│       │                    #   вокруг outbox: after-order-save / after-publish)
│       ├── events/          # Rabbit: RabbitConfig, RabbitOrderEventPublisher, PaymentCompletedListener,
│       │                    #   DeadLetterListener (manual ack + retry/DLQ);
│       │                    #   Kafka (этап 5): KafkaConfig (KafkaAdmin + NewTopic-бёны; с этапа 7 —
│       │                    #   MqProperties/OutboxProperties, max.block.ms), KafkaOrderEventPublisher
│       │                    #   (с этапа 7 — OrderEventSender, ходит в брокер только из relay),
│       │                    #   KafkaPaymentsEventsListener / KafkaInventoryEventsListener
│       │                    #   (через KafkaConsumerPipeline), KafkaDeadLetterListener
│       ├── outbox/          # Этап 7: transactional outbox — OutboxEntry (таблица outbox),
│       │                    #   OutboxEventType/OutboxStatus, OrderEventSender (порт к брокеру),
│       │                    #   OutboxOrderEventPublisher (реализация OrderEventPublisher: пишет
│       │                    #   событие в outbox, а не в Kafka), OutboxRelay (scheduled poll → publish
│       │                    #   с ack → PROCESSED / retry+backoff / FAILED), OutboxReplayer (replay
│       │                    #   FAILED, этап 8F), OutboxProperties (app.outbox.*), OutboxMetrics
│       ├── recovery/        # SagaRecoveryStatus (этап 10: статус компенсаций в /internal/recovery)
│       └── service/         # OrderService (createOrder + handlePaymentCompleted + cancel + saga:
│                            #   handleInventoryFailed → компенсация через PaymentRefunded/OrderCancelled,
│                            #   идемпотентно; этап 10: причина компенсации + SagaMetrics)
├── payment-service/         # :8081 — платежи
│   └── src/.../payment/
│       ├── api/             # controller ручных платежей, simulator-хуки, ProblemDetail,
│       │                    #   ConsumerFaultSimulatorController (этап 6)
│       ├── domain/          # Payment, ProcessedOrderEvent (маркер eventId, этап 6)
│       ├── persistence/     # JPA repository (+ ProcessedOrderEventRepository, этап 6)
│       ├── events/          # Rabbit: RabbitConfig, OrderCreatedListener, PaymentEventPublisher,
│       │                    #   DeadLetterListener;
│       │                    #   Kafka (этап 5): KafkaConfig, KafkaOrdersEventsListener
│       │                    #   (через KafkaConsumerPipeline), KafkaPaymentEventPublisher,
│       │                    #   KafkaDeadLetterListener
│       ├── service/         # PaymentService (processOrderCreated + ручные платежи + refund;
│       │                    #   этап 6: маркер eventId в одной транзакции с платёжной операцией;
│       │                    #   этап 8: refund по PaymentRefunded — saga-компенсация)
│       └── simulator/       # симуляция сбоев шлюза (fail-all / decline-all / slowdown, этап 10) +
│                            #   ConsumerFaultSimulator (этап 6)
├── inventory-service/       # :8082 — резерв товаров (RabbitMQ topic, этап 4; Kafka saga, этап 8)
├── notification-service/    # :8083 — уведомления (RabbitMQ topic, полиглотовая очередь, этап 4)
├── audit-service/           # :8084 — аудит (RabbitMQ fanout, этап 4)
├── security-lab/            # Этап 15: безопасность и отказоустойчивость брокеров (standalone + IT)
│   └── src/.../securitylab/
│       ├── SecurityLabApplication + SecurityProperties (сценарий: kafka-secure / rabbit-secure / rabbit-quorum)
│       └── lab/
│           ├── SecurityConstants          # единственный источник правды: принципы, пароли, топология,
│           │                              #   порты (IT + standalone + compose используют одно и то же)
│           ├── kafka/KafkaSecurityDemo    #   standalone: SASL_SSL + ACL + RF=3/minISR/acks=all
│           └── rabbit/RabbitSecurityDemo, RabbitQuorumDemo
│                                          #   standalone: AMQPS + vhost/permissions + quorum queue
├── analytics-service/       # :8090 — Этап 16: Kafka Streams (stateful-обработка, realtime-аналитика)
│   └── src/.../analytics/
│       ├── AnalyticsServiceApplication + AnalyticsProperties
│       ├── api/AnalyticsController        # /health, /topology, /state, /metrics, POST /replay
│       └── streams/
│           ├── AnalyticsTopology          # KStream/KTable: counts, sums, windows, watermark, late
│           ├── AnalyticsTopics            # имена outgoing-топиков (analytics.*) + store names + changelog
│           ├── EventView, JsonSerde       # parse envelope → view; JSON-serde (не роняет поток)
│           ├── LateCheck                  # чистая логика late-отсечки (per-product watermark + grace)
│           ├── EnvelopeTimestampExtractor # event-time из occurredAt (иначе partition timestamp)
│           ├── StreamsManager             # start/stop/replay (offsets→earliest + stateDir wipe), state snapshot
│           └── StreamsMetrics(+)State     # input/output rate, late, e2e latency, state size, commit interval
├── connect-lab/             # Этап 17: Kafka Connect (standalone против compose + IT)
│   └── src/.../connectlab/
│       ├── ConnectLabApplication + ConnectProperties (scenario=connect, steps, kafka/connect/postgres/file)
│       └── lab/
│           ├── ConnectConstants           # единственный источник правды: образы, темы, таблицы, коннекторы, учётка PG
│           ├── ConnectRestClient          # тонкий REST-клиент worker'а (8083) — без kafka-connect-зависимостей
│           ├── ConnectScenarios           # ядро шагов [0]..[8]: одинаково для standalone и IT
│           └── ConnectLab                 # ApplicationRunner: выбор шагов --app.connect.steps=1,2,3
├── (test) security-lab/src/test/...
    ├── lab/certs/TlsKit           # генерация self-signed CA + сертификатов (Docker, на время IT)
    ├── lab/kafka/SecureKafkaCluster  # 3 брокера KRaft (GenericContainer): SASL_SSL, ACL, stop/start брокера
    ├── lab/rabbit/SecureRabbitCluster # 3 узла RabbitMQ (AMQPS, vhost, permissions, quorum, stop/start узла)
    └── lab/{KafkaSecurity,RabbitSecurity,RabbitQuorum}IntegrationTest
                                    #   без Docker — пропускаются (DockerCondition, как в load-lab)
└── (test) connect-lab/src/test/...
    ├── lab/ConnectRestClientTest  # unit (без Docker): fake-worker на JDK HttpServer (что шлём, как разбираем, 404/409)
    └── lab/ConnectLabIntegrationTest  # Testcontainers: Kafka (2 listener'а) + Postgres + worker (тот же image,
                                    #   CMD kafka-connect.sh); без Docker — пропускаются (DockerCondition)
```

Каталоги `*/src/main/resources/db/migration/<модуль>/` — Flyway-миграции
(схема — только из миграций, `ddl-auto: validate`); у order-service с этапа 8
таблицы saga-маркеров и outbox, у payment-service — маркеры eventId.

## Запуск

Требования: Java 17, Maven 3.9+, Docker.

### 1. Поднять PostgreSQL и RabbitMQ

```bash
docker compose --profile postgres --profile rabbitmq up -d
docker compose ps        # дождаться healthy у обоих сервисов
```

Создаются:
- БД `orderdb` и `paymentdb` (PostgreSQL 5432, логин/пароль `app`/`app`);
- RabbitMQ: AMQP на **5672**, management UI на **15672** (логин/пароль `app`/`app`).

Подключение сервисов настраивается переменными окружения (значения по
умолчанию совпадают с compose — просто запускать `spring-boot:run`):

| Переменная | По умолчанию |
|---|---|
| `RABBITMQ_HOST` | `localhost` |
| `RABBITMQ_PORT` | `5672` |
| `RABBITMQ_USER` | `app` |
| `RABBITMQ_PASSWORD` | `app` |

> ⚠️ Если локально уже запущен PostgreSQL (порт 5432), остановите его сервис
> до `docker compose up` (или смените порт маппинга в compose).

### 2. Запустить сервисы (два терминала)

```bash
mvn -pl payment-service spring-boot:run     # :8081 (порядок не важен)
mvn -pl order-service   spring-boot:run     # :8080
```

### 3. Проверить API через curl

```bash
# Создать заказ. ВАЖНО: ответ возвращается СРАЗУ со статусом CREATED,
# платёж пройдёт асинхронно по событию.
curl -s -X POST http://localhost:8080/api/orders \
  -H 'Content-Type: application/json' \
  -H 'X-Correlation-Id: my-trace-1' \        # необязательный заголовок
  -d '{"customerId": "customer-1", "amount": 250.00}'

# Через 1-2 секунды проверить статус заказа — он должен стать PAID:
curl -s http://localhost:8080/api/orders/<ORDER_ID>

# Список заказов
curl -s http://localhost:8080/api/orders

# Ручной платёж (REST, как в этапе 1)
curl -s -X POST http://localhost:8081/api/payments \
  -H 'Content-Type: application/json' \
  -d '{"orderId": "<UUID>", "amount": 100.00}'
curl -s http://localhost:8081/api/payments/<PAYMENT_ID>

# Сбой платёжного шлюза (этап 3): шлюз временно недоступен -> transient-ошибка ->
# retry с backoff (1s/2s/4s). Пока шлюз down, платёж остаётся PENDING,
# заказ CREATED. После DELETE (шлюз «ожил») одна из retry-доставок проходит:
# платёж COMPLETED, заказ PAID.
curl -s -X POST  http://localhost:8081/internal/simulator/fail-all
curl -s -X POST http://localhost:8080/api/orders \
  -H 'Content-Type: application/json' \
  -d '{"customerId": "customer-2", "amount": 10.00}'
# посмотреть, где сейчас событие (retry-очередь или уже обработано):
docker exec mq-study-rabbitmq rabbitmqctl list_queues name messages
curl -s -X DELETE http://localhost:8081/internal/simulator/fail-all
# через 1-2 секунды заказ должен стать PAID (retry нашёл «оживший» шлюз).
# Если шлюз НЕ вернуть — через ~7s событие уйдёт в orders.dlq (см. «Этап 3»).
```

Ошибки возвращаются в формате RFC 7807 ProblemDetail (`400` — валидация,
`404` — не найдено).

### 4. Посмотреть RabbitMQ Management UI

Откройте **http://localhost:15672** (логин/пароль `app`/`app`):

- **Exchanges** → `orders.exchange` (topic): видно, сколько сообщений прошло;
- **Queues** → `payments.order-created` и `orders.payment-completed`
  (плюс 2 retry-очереди и `orders.dlq` — см. «Этап 3»):
  «Get message(s)» → «Get Message(s)» — можно вытащить и посмотреть JSON
  сообщения (и заголовок `__TypeId__`) прямо из очереди;
- **Bindings**: правила маршрутизации exchange → queue;
- **Consumers**: кто сейчас слушает какую очередь (остановите payment-service —
  consumer исчезнет, а сообщения начнут копиться в очереди).

Полезные команды (вместо UI):

```bash
docker exec mq-study-rabbitmq rabbitmqctl list_queues name messages
docker exec mq-study-rabbitmq rabbitmqctl list_exchanges name type
docker exec mq-study-rabbitmq rabbitmqctl list_bindings
```

### 5. Запустить Kafka-версию (этап 5)

Кafka — **параллельный** путь тех же событий `OrderCreated`/`PaymentCompleted`
для order-service и payment-service. RabbitMQ остаётся дефолтом; Kafka
включается Spring-профилем `kafka` (переключает `app.rabbitmq.enabled=false`,
`app.kafka.enabled=true`). Теория и команды — в разделе «Этап 5».

```bash
# брокер (KRaft, один контейнер, порт 9092):
docker compose --profile kafka up -d

# два терминала — ТОЛЬКО order и payment (в Kafka-режиме):
mvn -pl order-service spring-boot:run -Dspring-boot.run.profiles=kafka
mvn -pl payment-service spring-boot:run -Dspring-boot.run.profiles=kafka

# happy path — как в RabbitMQ-режиме:
curl -s -X POST http://localhost:8080/api/orders -H 'Content-Type: application/json' \
     -d '{"customerId":"c-1","amount":"10.00"}'
curl -s http://localhost:8080/api/orders/<orderId>   # 1–2 с → PAID

# инспекция Kafka (простой «UI» — infra/kafka/kafka-view.sh):
./infra/kafka/kafka-view.sh topics                        # orders.events, payments.events, *.dlt
./infra/kafka/kafka-view.sh partitions orders.events      # партиции и лидеры
./infra/kafka/kafka-view.sh offsets orders.events         # begin/end offset
./infra/kafka/kafka-view.sh groups                        # consumer'ы: payments-group, orders-group
./infra/kafka/kafka-view.sh group payments-group          # кто какую партицию читает, lag
./infra/kafka/kafka-view.sh tail orders.events 50         # последние сообщения (key + JSON)
./infra/kafka/kafka-view.sh send orders.events <orderId> '{...}'   # послать сообщение вручную
```

## Тесты

```bash
mvn verify                 # все тесты всех модулей (нужен Docker)
mvn -pl common verify            # контракты JSON-событий
mvn -pl order-service verify     # только order-service
mvn -pl payment-service verify   # только payment-service
```

Интеграционные тесты поднимают **PostgreSQL и RabbitMQ через Testcontainers**
(`postgres:16-alpine`, `rabbitmq:3.13-management-alpine`), с этапа 5 — также
**Apache Kafka** (`apache/kafka:3.7.0`, KRaft) и используют реальные
Flyway-миграции. E2E-тест order-service поднимает **настоящий** payment-service
в той же JVM (случайный порт, вторая БД, тот же брокер) и гоняет полный
событийный путь. Для проверки сообщений «в воздухе» E2E-тест объявляет
«шпионскую» очередь `it.spy-events` (binding на оба routing key) и читает из
неё копии событий. Kafka-E2E (`KafkaIntegrationTest`) — тот же приём, но на
Testcontainers Kafka: полный платёжный путь, распределение по партициям,
consumer groups, manual offsets и DLT.

Если Docker-демон недоступен, интеграционные тесты **пропускаются** (disabled),
unit-тесты исполняются — сборка не падает.

### Список тестов (финальный, этап 11)

Всего: **356 тестов** — **279 unit** (без Docker) + **77 интеграционных** на
Testcontainers (PostgreSQL 16 / RabbitMQ 3.13 / Kafka 3.7; без Docker-демона
пропускаются, сборка не падает).

| Модуль | Unit | Интеграционные (Docker) |
|---|---|---|
| `common` | 123 (`KafkaConsumerPipelineTest` 31, `EventEnvelopeCodecTest` 16, `EventContractsTest` 15, `EventJsonTest` 9, `CorrelationContextTest` 9, `ConsumerMetricsTest` 8, `EventValidationTest` 6, `RecoveryMetricsTest` 7, `ConfirmingPublisherTest` 5, `DlqMetricsTest` 5, `MqPropertiesTest` 4, `SagaMetricsTest` 3, `CorrelationIdFilterTest` 3, `ProducerMetricsTest` 2) | — |
| `order-service` | 73 (`OrderServiceTest` 36, `OutboxReplayerTest` 11, `OutboxRelayTest` 10, `PaymentCompletedListenerTest` 9, `KafkaOrderEventPublisherTest` 3, `OutboxOrderEventPublisherTest` 3, `KafkaModeContextSmokeTest` 1) | 48 (`SagaIntegrationTest` 6, `IdempotencyIntegrationTest` 8, `KafkaIntegrationTest` 7, `OrderApiIntegrationTest` 6, `RouteIntegrationTest` 6, `OutboxIntegrationTest` 6, `OutboxReplayIntegrationTest` 5, `ReliabilityIntegrationTest` 2, `OrderApiWithoutConsumerIntegrationTest` 1, `PublisherFailureIntegrationTest` 1) |
| `payment-service` | 45 (`PaymentServiceTest` 26, `OrderCreatedListenerTest` 13, `OrderCreatedListenerMetricsTest` 6) | 29 (`FinalIncidentIntegrationTest` 8, `RecoveryIntegrationTest` 6, `BackpressureIntegrationTest` 4, `PaymentApiIntegrationTest` 4, `DlqReplayIntegrationTest` 3, `PaymentConcurrencyIntegrationTest` 2, `ObservabilityIntegrationTest` 2) |
| `inventory-service` | 30 (`InventoryServiceTest` 18 (включая nested `Stage8Reservations`), `KafkaPaymentsEventsListenerTest` 8, `OrderCreatedListenerTest` 4) | — |
| `notification-service` | 5 (`OrderEventListenerTest`) | — |
| `audit-service` | 3 (`AuditListenerTest`) | — |

Ключевые интеграционные классы (детали — в разделах соответствующих этапов):

| Тест | Что проверяет |
|---|---|
| `OrderApiIntegrationTest` (6) | **E2E через RabbitMQ**: 201 `CREATED` → `PAID`; платёж `COMPLETED` в paymentdb; JSON событий (шпион-очередь) + один `correlationId`; retry E2E; 400/404/список |
| `ReliabilityIntegrationTest` (2) | **retry/DLQ на реальном RabbitMQ**: transient → 4 доставки → DLQ с `x-retry-count=3`+`x-death`; non-retryable → сразу DLQ |
| `KafkaIntegrationTest` (7) | **Kafka (этап 5)**: полный платёжный путь; key=orderId → одна партиция; consumer group; manual offsets; retry → DLT |
| `IdempotencyIntegrationTest` (8) | **этап 6**: дубли eventId — ровно одна бизнес-операция (marкер + DB-unique) |
| `OutboxIntegrationTest` (6) / `OutboxReplayIntegrationTest` (5) | **этап 7/8F**: событие в outbox в одной транзакции с заказом; relay → Kafka; сбой relay → FAILED → replay → PROCESSED |
| `SagaIntegrationTest` (6) | **этап 8/10**: saga happy (CONFIRMED) и компенсация (InventoryFailed → refund → CANCELLED); идемпотентные дубли; `mq.saga.compensations` с одним reason в обоих фазах |
| `BackpressureIntegrationTest` (4) | **этап 8E**: prefetch/concurrency/max-poll.records ограничивают параллелизм |
| `DlqReplayIntegrationTest` (3) | **этап 8C**: list/replay DLT, целевой replay по eventIds, метрики |
| `PaymentConcurrencyIntegrationTest` (2) | **этап 8B**: конкурентные дубли — ровно один платёж |
| `RecoveryIntegrationTest` (6) | **этап 8F**: `GET /internal/recovery` (outbox+DLT+saga) отражает состояние; Kafka down → pending, нет потери |
| `ObservabilityIntegrationTest` (2) | **этап 9**: correlationId в метриках/логах, /actuator/prometheus отдаёт mq_* |
| `FinalIncidentIntegrationTest` (8) | **этап 10**: полный сценарий инцидента (поток → slowdown → lag → краш+rebalance → дубли без дублей → poison → DLT → recovery) |

### Список тестов (этап 3, история)

Модуль `common` (без Docker):

| Тест | Что проверяет |
|---|---|
| `EventJsonTest` (3) | JSON-контракт событий: поля, `amount` как число, `occurredAt` ISO-8601, round-trip сериализации/десериализации |
| `MqPropertiesTest` (4) | `MqProperties`: значения по умолчанию; exponential backoff `base·2^attempt` (1s → 2s → 4s) |
| `ConfirmingPublisherTest` (5) | publisher confirms (моки AMQP): ack → успех; nack → `EventPublishException`; таймаут ожидания → `EventPublishException`; недоступный брокер → `EventPublishException`; persistent-флаг сообщения |

Модуль `payment-service` (4 интеграционных теста — Docker):

| Тест | Что проверяет |
|---|---|
| `PaymentServiceTest` (11) | unit: `handleOrderCreated` → `PENDING → COMPLETED` + публикация `PaymentCompleted`; **идемпотентность redelivery**: дубль при COMPLETED/FAILED — игнор, при PENDING — повторная обработка; transient-ошибка → платёж остаётся `PENDING`; non-retryable → `FAILED`; ручные платежи |
| `OrderCreatedListenerTest` (9) | unit, таблица ошибок consumer'а: успех → `basicAck`; transient (есть попытки) → копия в retry-очередь (`x-retry-count+1`, TTL 1s→2s) + `basicAck` оригинала; retry исчерпаны → `basicNack(requeue=false)` (DLQ); `NonRetryableException` → сразу DLQ; `DataAccessException` → как transient; `EventPublishException` → как transient; unexpected → DLQ; poison (битый JSON) → DLQ без вызова сервиса |
| `PaymentApiIntegrationTest` (4) | REST+PostgreSQL+RabbitMQ: создание платежа 201+`COMPLETED`; сбой шлюза → `FAILED`; 400; 404 |

Модуль `order-service` (10 интеграционных тестов — Docker):

| Тест | Что проверяет |
|---|---|
| `OrderServiceTest` (10) | unit: создание → `CREATED` + `OrderCreated` со всеми полями; `correlationId` из заголовка / генерация; `handlePaymentCompleted`: `CREATED → PAID`, неизвестный заказ, повтор — no-op; `get`/`list` |
| `PaymentCompletedListenerTest` (9) | unit, таблица ошибок consumer'а (аналог `OrderCreatedListenerTest` для order-service) |
| `OrderApiIntegrationTest` (6) | **E2E через RabbitMQ**: 201 `CREATED` сразу → `PAID`; платёж `COMPLETED` в БД payment-service; JSON событий в очереди (шпион) + один `correlationId` во всём пути; **retry E2E**: шлюз down → backoff-доставки → `PAID` и ровно одна запись платежа; 400; 404; список |
| `OrderApiWithoutConsumerIntegrationTest` (1) | payment-service не запущен → заказ `CREATED`, событие ждёт в `payments.order-created` |
| `ReliabilityIntegrationTest` (2) | **retry/DLQ на реальном RabbitMQ**: transient-ошибка → 4 доставки (0s/1s/2s/4s) → DLQ с `x-retry-count=3` + `x-death`, платёж `PENDING`, заказ `CREATED`; non-retryable → сразу DLQ (без `x-retry-count`), платёж `FAILED`. DLQ на время проверки паузится (`rabbitmqctl pause_queue`), сообщение читается через `basicGet` |
| `PublisherFailureIntegrationTest` (1) | **publisher confirms / сбой публикации**: broker down → `POST /api/orders` возвращает 500 «не подтверждено брокером», заказ сохранён в БД (`CREATED`) — событие не потеряно молчаливо |

Всего: **65 тестов** (51 unit + 14 интеграционных на Testcontainers).

## Критерий готовности этапа 2 (история)

- [x] RabbitMQ 3.13 (management UI) в docker-compose, профиль `rabbitmq`, порты 5672/15672, учётка через переменные окружения.
- [x] order-service публикует `OrderCreated` (JSON) при создании заказа; `correlationId` — из `X-Correlation-Id` или новый.
- [x] payment-service consumes `OrderCreated`: платёж `PENDING → COMPLETED`, публикует `PaymentCompleted`.
- [x] order-service consumes `PaymentCompleted`: заказ `CREATED → PAID`.
- [x] Топология: `orders.exchange` (topic), `payments.order-created`, routing key `order.created`, binding; **manual ack** в обоих consumer'ах.
- [x] Логи получения/обработки каждого сообщения с `eventId`, `orderId`, `correlationId`.
- [x] README: понятия, путь сообщения, команды запуска, Management UI.
- [x] Тесты: E2E с Testcontainers RabbitMQ, JSON-сериализация, `correlationId`.
- [x] `mvn verify` зелёный; retry/DLQ/confirms/идемпотентность НЕ добавлены (этапы 3-4).
- [x] Тег `stage-2`.

## Критерий готовности этапа 3

- [x] **Manual acknowledgement** в consumer'е payment-service: `basicAck` только после успешной обработки; non-retryable ошибки отклоняются явно (`basicNack(requeue=false)`).
- [x] **Retry**: ограниченное число попыток (`max-retries: 3`), exponential backoff (`backoff-base: 1s` → 1s, 2s, 4s), через отдельные retry-очереди + per-message TTL; после исчерпания — DLQ.
- [x] **DLQ**: dead-letter exchange `orders.exchange.dlx`, очередь `orders.dlq`, основные очереди с `x-dead-letter-exchange`; отдельный consumer `DeadLetterListener` — логирует мёртвые сообщения.
- [x] **Publisher confirms** в order-service (и payment-service): публикация успешна только после подтверждения брокера; при сбое — лог + событие НЕ считается доставленным (API 500, заказ в БД).
- [x] **Иерархия ошибок**: `TransientException` (пример: шлюз временно down), `NonRetryableException` (пример: шлюз отклонил платёж), `PoisonMessageException` (битый JSON) в common.
- [x] README: manual ack, `basicAck`, `basicNack`, requeue, retry, DLQ, publisher confirms; сценарии (consumer упал до ack, исключение в consumer'е, redelivery, retry исчерпаны, сбой публикации); validation-команды.
- [x] Тесты: успешная обработка + ack; transient → retry; retry исчерпаны → DLQ; non-retryable → сразу DLQ; publisher confirm; сбой публикации без молчаливой потери; идемпотентность redelivery (уникальность платежа).
- [x] Transactional outbox и полная БД-идемпотентность НЕ добавлены (этап 5).
- [x] `mvn verify` зелёный (unit; интеграционные — при наличии Docker).
- [x] Тег `stage-3`.

---

## Этап 4: routing — direct, topic, fanout (пять сервисов, доменная шина событий)

В этапе 2–3 был один exchange (topic) и три consumer'а. В этапе 4 топология
расширяется до **трёх типов exchange**, добавляются три новых сервиса
(`inventory-service`, `notification-service`, `audit-service`), новые события
(`OrderPaid`, `OrderCancelled`, `InventoryReserved`, `InventoryFailed`),
сценарий отмены заказа и сквозной `correlationId`.

### Что такое routing: routing key и binding key

* **routing key** — строка, которую **producer** присваивает сообщению при
  публикации: `convertAndSend(exchange, ROUTING_KEY, event)`. Для direct и
  topic exchange — это «адрес»; для fanout — игнорируется.
* **binding key** — шаблон, с которым **очередь** подписана на exchange
  (binding). Брокер решает, попадёт ли сообщение в очередь, сопоставляя
  routing key сообщения с binding key'ами подписок — правила зависят от типа
  exchange.
* Одна очередь может иметь несколько binding (например, `notifications.order-events`
  подписана на `order.created` И на `order.paid` — это **полиглотовая очередь**:
  в одной очереди разные типы событий, тип отличаем по заголовку `__TypeId__`).

### Три типа exchange (сравнение)

| Тип | Правило маршрутизации | Пример в проекте |
|---|---|---|
| **DIRECT** | routing key должен быть **равен** binding key, побайтно | `orders.direct`: платёжному сервису нужен ТОЛЬКО `order.created`, и ни один другой ключ не «просочится» в его очередь |
| **TOPIC** | routing key сопоставляется с binding key как **шаблон по `.`**; `*` = ровно одно слово, `#` = ноль или более слов | `orders.exchange`: доменная шина; `order.*`, `inventory.*`, `payment.completed` — разные подписчики выбирают себе «свои» события по паттерну |
| **FANOUT** | ключ **игнорируется**; сообщение копируется во ВСЕ связанные очереди | `orders.fanout`: аудит получает копию **каждого** события; добавить новое событие в аудит — ноль изменений кода |

Почему платёжный сервис переведён на `orders.direct` (а не на topic, как в
этапе 2–3): у него ровно один интересующий routing key, и direct — самый
«честный» способ выразить «только `order.created` и ничего больше».

### Топология (все имена — в `common` → `RabbitConstants`, объявления — в `RabbitTopology`)

Объявления топологии вынесены в **один общий класс**
`com.example.mq.common.rabbit.RabbitTopology` — каждый сервис импортирует его
(`@Import(RabbitTopology.class)`), и в каждом контексте `RabbitAdmin`
декларирует всю топологию. Durable-объявления идентичны → повторная
декларация из другого контекста не конфликтует (это легальный способ
«общей схемы»). Следствие: очередь платёжного сервиса существует в брокере,
даже если платёжный сервис не запущен (сообщения копятся).

```
Exchanges:
  orders.exchange (TOPIC)   — доменная шина событий
  orders.direct (DIRECT)    — платёжный путь: только order.created
  orders.fanout  (FANOUT)   — копирование ВСЕХ событий в аудит
  orders.exchange.dlx (TOPIC) — dead-letter (этап 3)

Queue                ← exchange                 binding key
─────────────────────────────────────────────────────────────────────
payments.order-created     orders.direct          order.created            (+DLX)
orders.payment-completed   orders.exchange        payment.completed        (+DLX)
inventory.order-created    orders.exchange        order.created
notifications.order-events orders.exchange        order.created, order.paid
audit.events               orders.fanout          (нет ключа)

retry (этап 3):
payments.order-created.retry    orders.exchange    order.created.retry     (DLX → orders.direct)
orders.payment-completed.retry  orders.exchange    payment.completed.retry (DLX → orders.exchange)

DLQ (этап 3):
orders.dlq                       orders.exchange.dlx  order.created.dlq, payment.completed.dlq
```

### Схема маршрутизации событий

```
                       OrderCreated (order.created)
  order-service ─────►┬──────────────► orders.direct ────────────► payments.order-created ─► payment-service
                      ├──────────────► orders.exchange ─┬────────► inventory.order-created ─► inventory-service
                      │                                  ├────────► notifications.order-events ─► notification-service
                      │                                  └────────► orders.payment-completed* (только payment.completed)
                      └──────────────► orders.fanout ────────────► audit.events ─► audit-service

                       OrderPaid (order.paid)      — только topic + fanout (payment НЕ получает)
                       OrderCancelled (order.cancelled) — topic + fanout (функциональных подписчиков нет — аудит)
                       PaymentCompleted (payment.completed) — topic + fanout
                       InventoryReserved/InventoryFailed (inventory.*) — topic + fanout

  * orders.payment-completed подписана на orders.exchange с ключом payment.completed:
    OrderCreated/OrderPaid/OrderCancelled в неё НЕ попадают (topic-фильтрация).
```

**Главная наблюдаемая разница трёх типов** (проверяется E2E-тестами):

| Событие | payments.order-created (direct) | inventory (topic) | notifications (topic, 2 binding) | audit (fanout) |
|---|---|---|---|---|
| `order.created` | ✅ | ✅ | ✅ (ORDER_CREATED) | ✅ |
| `order.paid` | ❌ (ключ не совпадает с `order.created`) | ❌ (нет binding) | ✅ (ORDER_PAID) | ✅ |
| `order.cancelled` | ❌ | ❌ | ❌ | ✅ |
| `payment.completed` | ❌ | ❌ | ❌ | ✅ |
| `inventory.*` | ❌ | ❌ | ❌ | ✅ |
| чужой ключ `totally.wrong.key` | ❌ | ❌ (никакой binding не совпал) | ❌ | ❌ (в fanout не опубликован) |

### Новые события (модуль `common`)

| Событие | Routing key | Публикует | Кто потребляет |
|---|---|---|---|
| `OrderPaidEvent` | `order.paid` | order-service (CREATED→PAID после PaymentCompleted) | notification (topic), audit (fanout) |
| `OrderCancelledEvent` | `order.cancelled` | order-service (CREATED→CANCELLED по `POST /api/orders/{id}/cancel`) | audit (fanout); функциональных consumer'ов нет — это легально |
| `InventoryReservedEvent` | `inventory.reserved` | inventory-service (товар на складе) | audit (fanout) |
| `InventoryFailedEvent` | `inventory.failed` | inventory-service (нет товара) | audit (fanout) |

Всё ещё **все события — records в `common`** с `eventId` и `correlationId`.
`OrderCancelled` публикуется **только при реальном переходе** CREATED→CANCELLED:
повторный cancel — idempotent no-op без события; cancel оплаченного заказа —
`409 Conflict`. `Order.correlationId` хранится в БД (миграция `V2`), чтобы
OrderPaid/OrderCancelled могли нести тот же id, что и исходный OrderCreated.

### Новые сервисы

**inventory-service** (порт 8082, PostgreSQL `inventorydb`) — consumer
`OrderCreated` (topic), producer `InventoryReserved`/`InventoryFailed`.
Идемпотентен по `orderId` (повтор — no-op). Состояние резерва — в БД.
«Склад» — симулятор (без внешней интеграции):

```bash
# режим «всё кончилось»: любой резерв → FAILED + InventoryFailed
curl -X POST http://localhost:8082/internal/simulator/out-of-stock
# снять режим
curl -X DELETE http://localhost:8082/internal/simulator/out-of-stock
# «кончился» только товар конкретного заказа
curl -X POST http://localhost:8082/internal/simulator/out-of-stock/<orderId>
# состояние резерва
curl http://localhost:8082/reservations/<orderId>
```

**notification-service** (порт 8083, **БД нет** — журнал в памяти) — полиглотовый
consumer: ОДНА очередь `notifications.order-events`, ДВЕ подписки на topic
(`order.created`, `order.paid`). Тип события определяется по заголовку
`__TypeId__` (ставит `Jackson2JsonMessageConverter`); событие «не моего» типа —
skip с debug-логом (очередь полиглотовая — это нормальная ситуация).

```bash
curl http://localhost:8083/notifications   # [{at, kind, orderId, correlationId}, ...]
```

**audit-service** (порт 8084, PostgreSQL `auditdb`) — consumer **fanout**: в
`audit.events` попадает КОПИЯ каждого события. Слушатель **типно-агностичен**:
берёт `eventId`/`correlationId`/`occurredAt` из JSON через `JsonNode`, тип — из
заголовка `__TypeId__` (fallback — поле `eventId`/имя класса), полное тело
хранит как-есть. Новое событие в аудит попадает **без изменения кода** —
достаточно публиковать его в fanout.

```bash
curl http://localhost:8084/audits   # последние 100 записей, newest first
```

### Надёжность в новых сервисах (обоснованное упрощение)

`inventory/notification/audit` — **auto-ack + ошибка логируется и глотается**.
Обоснование: (1) у каждого сервиса своя очередь — сбой одного consumer'а не
блокирует доставку другим (RabbitMQ доставляет в каждую подписанную очередь
независимо); (2) аудит и уведомления — «nice-to-have» копии, а не источник
истины; (3) полная машина (manual ack + retry + DLQ) уже осваивается в
order/payment в этапе 3. Отказ inventory (no stock) — это **нормальный бизнес-
ответ** (InventoryFailed), а не сбой доставки.

### Проверка руками (validation-команды)

```bash
# --- 0. инфраструктура: postgres (4 БД) + rabbitmq, 5 сервисов (порты 8080-8084) ---
docker compose --profile postgres --profile rabbitmq up -d
# 5 окон:
#   mvn -pl order-service spring-boot:run
#   mvn -pl payment-service spring-boot:run
#   mvn -pl inventory-service spring-boot:run
#   mvn -pl notification-service spring-boot:run
#   mvn -pl audit-service spring-boot:run

# --- 1. happy path: заказ → PAID ---
curl -s -X POST http://localhost:8080/api/orders -H 'Content-Type: application/json' \
     -d '{"customerId":"c-1","amount":"10.00"}'
# дождитесь PAID:
curl -s http://localhost:8080/api/orders/<orderId>          # status=PAID, correlationId=…
curl -s http://localhost:8082/reservations/<orderId>        # RESERVED
curl -s http://localhost:8083/notifications                 # ORDER_CREATED + ORDER_PAID
# аудит: 4 записи с этим correlationId (OrderCreated, InventoryReserved,
#        PaymentCompleted, OrderPaid) — в том числе OrderPaid, которого нет в topic-очередях
curl -s http://localhost:8084/audits | python -m json.tool | grep -A2 correlation

docker exec mq-study-rabbitmq rabbitmqctl list_queues name messages
#   payments.order-created: 0, inventory.order-created: 0,
#   notifications.order-events: 0, audit.events: 0, orders.dlq: 0

# --- 2. cancel: CREATED → CANCELLED + OrderCancelled в аудит ---
curl -s -X POST http://localhost:8080/api/orders          # новый заказ
# сразу (пока не оплочен):
curl -s -X POST http://localhost:8080/api/orders/<id>/cancel
# повторно — idempotent (без нового события в аудит)
curl -s -X POST http://localhost:8080/api/orders/<id>/cancel
curl -s http://localhost:8080/api/orders/<id>             # CANCELLED
# audit: ровно ОДНА запись OrderCancelled на этот correlationId

curl -s -X POST http://localhost:8080/api/orders/<paidId>/cancel   # 409 Conflict (уже PAID)

# --- 3. нет товара: InventoryFailed, ОСТАЛЬНЫЕ сервисы не заблокированы ---
curl -X POST http://localhost:8082/internal/simulator/out-of-stock
curl -s -X POST http://localhost:8080/api/orders -H 'Content-Type: application/json' \
     -d '{"customerId":"c-2","amount":"5.00"}'
curl -s http://localhost:8082/reservations/<orderId>        # FAILED, reason=OUT_OF_STOCK
# при этом: платёж прошёл (PAID), уведомление пришло — сбой inventory
# затронул только его собственную очередь
curl -X DELETE http://localhost:8082/internal/simulator/out-of-stock

# --- 4. fanout «слеп»: аудит видит события, которых нет ни в одной topic-очереди ---
# OrderPaid/OrderCancelled/Inventory* не подписаны ни на одну рабочую очередь,
# кроме audit.events — проверьте, что их записей в аудит больше, чем у других типов.

# --- 5. «чужой» routing key никуда не попадает ---
# (E2E-тест): publish orders.exchange с ключом totally.wrong.key
#   → в payments/inventory/notifications: 0 сообщений (никакой binding не совпал),
#     в audit: 0 записей (в fanout не публиковался)
```

### Критерии завершения этапа 4

- [x] Три типа exchange в топологии: `orders.direct` (платежи), `orders.exchange` (topic, доменные события), `orders.fanout` (аудит); общий `RabbitTopology` в `common`, `@Import` во всех 5 сервисах.
- [x] Новый модуль `common`: `OrderPaidEvent`, `OrderCancelledEvent`, `InventoryReservedEvent`, `InventoryFailedEvent`; все события несут `correlationId`.
- [x] `order-service`: `Order.correlationId` в БД (миграция V2), `OrderPaid` после CREATED→PAID, сценарий `POST /{id}/cancel` (CANCELLED; idempotent; 409 на PAID), `OrderCancelled` только при реальном переходе.
- [x] `payment-service`: публикует `PaymentCompleted` в topic И в fanout.
- [x] `inventory-service` (новый модуль, порт 8082, `inventorydb`): consumer OrderCreated, producer InventoryReserved/InventoryFailed, идемпотентность, симулятор out-of-stock, GET /reservations/{id}.
- [x] `notification-service` (новый модуль, порт 8083, без БД): полиглотовая очередь (order.created + order.paid), тип по `__TypeId__`, GET /notifications.
- [x] `audit-service` (новый модуль, порт 8084, `auditdb`): fanout, типно-агностичный listener, GET /audits (последние 100).
- [x] Unit-тесты: новые события (JSON), order (cancel/OrderPaid/conflict), inventory (4), notification (5, включая «чужое» событие и poison), audit (3).
- [x] E2E `RouteIntegrationTest` (Testcontainers, 5 сервисов в одном JVM, 6 тестов): OrderCreated через direct к платежу; OrderPaid — в notification, но НЕ в payment; fanout доставляет ВСЕ события в аудит; чужой routing key никуда не течёт; сбой inventory не блокирует остальные consumer'ы; OrderCancelled доходит до аудита.
- [x] README: direct/fanout/topic, routing key vs binding key, схема routing, таблица «событие → очереди», симуляторы, validation-команды.
- [x] `mvn verify` зелёный (69 unit; 20 интеграционных — при наличии Docker).
- [x] Тег `stage-4`.

---

## Этап 5: Apache Kafka — topics, partitions, key, consumer groups, manual offsets, DLT

В этапах 2–4 весь платёжный путь шёл через **RabbitMQ** (dispatch: брокер
«разносит» сообщение consumer'ам, после ack сообщение удаляется). В этапе 5
тот же путь `OrderCreated → PaymentCompleted → PAID` дублируется на
**Apache Kafka** — модель, где сообщения **не удаляются «прочитанными»**:
топик — **append-only лог**, а у consumer'а есть своя позиция в нём (offset).

RabbitMQ и Kafka **сосуществуют**: по умолчанию работает RabbitMQ (этапы 3–4),
Kafka включается Spring-профилем `kafka`. Один и тот же сервис
(order-service / payment-service) умеет работать в обоих режимах —
переключается бёнами через `@ConditionalOnProperty`:

| Свойство | RabbitMQ-режим (дефолт) | Kafka-режим (профиль `kafka`) |
|---|---|---|
| `app.rabbitmq.enabled` | `true` | `false` |
| `app.kafka.enabled` | `false` | `true` |

В RabbitMQ-режиме бёны Kafka нет (и наоборот) — режимы взаимоисключающи
и не могут «случайно включиться оба».

### Брокер: `apache/kafka` (KRaft, без ZooKeeper)

В `docker-compose.yml` — профиль `kafka`: официальный образ
`apache/kafka:3.7.0` в режиме **KRaft** (контроллер и брокер — один узел,
ZooKeeper не нужен), порт **9092**, данные в именованном волюме `kafka_data`.
Локальное обучение: `auto.create.topics.enable=true`, 3 партиции по
умолчанию, репликация 1 (один узел). Поднимается отдельно:

```bash
docker compose --profile kafka up -d      # порт 9092
```

### Топология Kafka (топики, партиции, ключ)

| Топик | Партиции | Ключ | Контент (JSON) | Кто пишет | Кто читает (consumer group) |
|---|---|---|---|---|---|
| `orders.events` | 3 | `orderId` | `OrderCreated`, `OrderPaid`, `OrderCancelled` | order-service | payment-service — `payments-group` |
| `payments.events` | 3 | `orderId` | `PaymentCompleted` | payment-service | order-service — `orders-group` |
| `orders.events.dlt` | 1 | `orderId` | мёртвые OrderCreated + заголовки причины | payment-service | `payments-dlt-group` (логирование) |
| `payments.events.dlt` | 1 | `orderId` | мёртвые PaymentCompleted + заголовки причины | order-service | `orders-dlt-group` (логирование) |

Все имена — в `common` → `KafkaConstants` (аналог `RabbitConstants`).
**Топики создаёт `KafkaAdmin` order-service** — он single source of truth
для Kafka-топологии (аналог `RabbitTopology` из этапа 4): в `KafkaConfig`
объявлены `NewTopic`-бёны, `KafkaAdmin` подхватывает их из контекста и
создаёт/модифицирует при старте. `payment-service` KafkaAdmin **не включает**
(`KafkaAdminAutoConfiguration` исключена) — он только читает и пишет в
существующие топики.

#### Topic — это НЕ очередь (главное отличие от RabbitMQ)

В RabbitMQ очередь — «почтовый ящик»: сообщение доставлено → ack → удалено.
В Kafka **топик — лог** из N **партиций**:

```
topic orders.events (3 партиции):
partition 0: [off0][off1][off2][off3]...   ← записи только в конец (append-only)
partition 1: [off0][off1]...
partition 2: [off0][off1][off2]...
```

* сообщение **не удаляется** после прочтения — у каждой партиции просто
  растёт «хвостовой» offset;
* порядок **внутри партиции** строгий (как в очереди); между партициями
  не гарантируется;
* партиция — единица параллелизма: одна партиция читается **одним**
  consumer'ом из группы.

**Почему key = `orderId`**: Kafka шлёт запись в партицию
`hash(key) % N_partitions` (murmur2). Все события **одного заказа**
(`OrderCreated`, `OrderPaid`, `OrderCancelled` — один `orderId`) попадают в
**одну** партицию → внутри неё строго в порядке публикации → consumer видит
события заказа в правильном порядке (создан → оплачен → отменён). События
**разных** заказов распределяются по партициям → параллельная обработка.
Это «порядок на уровне бизнес-объекта» при параллелизме на уровне
темы в целом. (Проверяется E2E: 5 записей с одним ключом → одна партиция;
32 ключа → ≥2 партиции.)

**Key + value**: JSON-сообщение — это **value**; `orderId` — **key** записи
(`KafkaTemplate.send(new ProducerRecord<>(topic, orderId, json))`).
Сериализация — `StringSerializer`/`StringDeserializer` (как и в RabbitMQ —
JSON-строки, а не бинарные объекты).

### Consumer group: сколько процессов читает один топик

* **consumer group** — набор consumer'ов, читающих один и тот же топик:
  брокер делит партиции между ними (scale-out). `payments-group` читает
  `orders.events`, `orders-group` — `payments.events`.
* Внутри группы **каждая партиция — ровно у одного** consumer'а
  (E2E: два consumer'а в группе делят 3 партиции: пересечения нет,
  вместе — все три). Запись доставляется **одному** участнику группы —
  как очередь RabbitMQ («competing consumers»).
* **Две разные группы** читают один топик **каждая целиком** — как
  две подписки RabbitMQ (копия каждой группе, но на уровне групп, а не
  exchange).
* Позиция consumer'а — **committed offset** на партицию. Коммиты хранятся
  во внутреннем топике `__consumer_offsets` (реплицируется, переживает
  перезапуски). **После перезапуска** consumer в той же группе продолжает
  с **закоммиченного** offset — и не сначала, и не с дублем
  (E2E: прочитано 1-е, коммит, «перезапуск» → прочитано 2-е).
* Если committed offset **нет** (новая группа) — действует
  `auto.offset.reset`: в проекте `earliest` (читать с самого начала лога)
  — для учебного сценария «видим всё с начала».

### Semantics доставки: at-most-once / at-least-once / exactly-once

| Semantics | Когда | Как |
|---|---|---|
| **at-most-once** | коммит offset ДО обработки | сообщение может быть потеряно: offset сдвинули, а обработку не довели |
| **at-least-once** (проект) | коммит offset ПОСЛЕ обработки | сообщение может прийти **двойно**: обработали, упали до коммита → redelivery |
| **exactly-once** | Kafka-транзакции (в проекте НЕ используем) | брокер гарантирует «ровно один раз» — дорого и избыточно для обучения |

Мы выбираем **at-least-once**: offset коммитится только после успешной
обработки (`Acknowledgment.acknowledge()`), а дубли гасятся **идемпотентностью
на стороне consumer'а** (этап 3: платёж по `orderId` — уникальный, повтор
`OrderCreated` при `COMPLETED`/`FAILED` — no-op; этап 6: маркеры eventId —
каждое событие обрабатывается ровно один раз). Это и есть
«практический exactly-once» для бизнес-логики.

### Manual offset и обработка ошибок (аналог этапа 3, но «по-кафовски»)

RabbitMQ: ack/nack + retry-очереди + TTL. Kafka: **offset** + **DLT-топики**
(«retry-очередей с TTL» в этой модели нет). Consumer
(`KafkaOrderCreatedListener` / `KafkaPaymentCompletedListener`):

```
poll() → записи →
  обработка (в БД, идемпотентно):
    успех                          → (опубликовать результат, если нужен) →
                                       ack() [commit offset]
    Transient / Data / Publish-fail → retry в памяти (exponential backoff,
                                       MqProperties: 1s, 2s, 4s) — НЕ
                                       пересылаем в брокер, а повторяем
                                       ЭТУ ЖЕ запись
      retry исчерпаны              → publish в DLT (orders.events.dlt) → ack()
    NonRetryable / poison / unexpected → сразу publish в DLT → ack()
    DLT-publish не подтверждён     → НЕ ack (offset не двигается) →
                                       брокер redeliverит оригинал позже
```

* **offset коммитится только после обработки** (`Acknowledgment.acknowledge()`)
  — как `basicAck` в RabbitMQ. До ack'а запись не потеряна: если сервис упадёт,
  offset не сдвинется, и при перезапуске запись придёт снова (at-least-once).
* **DLT (dead-letter topic)** — аналог DLQ, но это **топик-лог**, а не очередь:
  мёртвое сообщение остаётся в логе (можно перечитывать и анализировать),
  а не «сидит в ящике». Записывается с **тем же key** (`orderId`) и
  заголовками `x-dl-source-topic` / `x-dl-reason`. Отдельная consumer-группа
  (`*-dlt-group`) просто логирует мёртвые записи.
* **Почему DLT, а не retry-очереди с TTL**: в Kafka «повтор» — это не
  «переслать в другую очередь с задержкой», а «повторить ЭТУ же запись
  локально». Ограниченное число повторений (3) с backoff из `MqProperties`
  (1s/2s/4s) выполняется в памяти listener'а. После исчерпания — DLT.
* **Иерархия ошибок** — та же из `common` (`TransientException`,
  `NonRetryableException`, `PoisonMessageException`, `EventPublishException`).
* **Producer-подтверждения**: `acks=all` + синхронный `.get()` на future
  (таймаут из `MqProperties.confirm-timeout`) — аналог publisher confirms
  из этапа 3: публикация считается успешной только после подтверждения
  брокера, иначе `EventPublishException`.

**Ограничение (осознанное)**: retry в памяти **блокирует партицию** на время
backoff (записи этой партиции ждут). Для обучения приемлемо; в production —
`@RetryableTopic` / внешние retry-топики (этап 7).

### RabbitMQ vs Kafka в этом проекте (сравнение моделей)

| Аспект | RabbitMQ (этапы 3–4) | Kafka (этап 5) |
|---|---|---|
| Модель | брокер **разносит** сообщения (work queue / pub-sub) | **лог** событий; consumer'ы сами тянут |
| Жизненный цикл | сообщение в очереди до ack, затем **удаляется** | **persist-лог**; offset — позиция в нём |
| Масштабирование чтения | очередь → N consumer'ов (competing) | партиция → один consumer; N партиций → N consumer'ов |
| Повтор доставки | retry-очереди + TTL + redelivery | повтор ЭТОЙ записи локально (или DLT) |
| Мёртвые | DLQ (очередь) | **DLT** (топик-лог) |
| Порядок | в пределах очереди | в пределах партиции (key) |
| Пере-чтение истории | нет (удалено) | **да** (offset-лог) |

Оба транспорта в проекте несут **одни и те же события** (`OrderCreated`,
`PaymentCompleted`) и **одну бизнес-логику** (`OrderService`/`PaymentService`
идемпотентны). RabbitMQ остаётся дефолтом (этапы 3–4, routing, 5 сервисов);
Kafka — платёжный дубль для освоения лог-модели.

### Запуск Kafka-режима

```bash
# 1) инфраструктура: postgres + kafka
docker compose --profile postgres --profile kafka up -d

# 2) ТОЛЬКО order-service и payment-service — в Kafka-профиле
#    (inventory/notification/audit остаются на RabbitMQ — это OK:
#     Kafka-режим затрагивает только платёжный дубль)
mvn -pl order-service spring-boot:run -Dspring-boot.run.profiles=kafka
mvn -pl payment-service spring-boot:run -Dspring-boot.run.profiles=kafka

# 3) happy path — как в RabbitMQ-режиме
curl -s -X POST http://localhost:8080/api/orders -H 'Content-Type: application/json' \
     -d '{"customerId":"c-1","amount":"10.00"}'
curl -s http://localhost:8080/api/orders/<orderId>    # 1–2 с → PAID

# 4) DLT-сценарии (симуляторы payment-service — те же, что в этапе 3)
curl -X POST  http://localhost:8081/internal/simulator/fail-all      # transient
curl -X POST  http://localhost:8081/internal/simulator/decline-all   # non-retryable
#   ...после каждого: ./infra/kafka/kafka-view.sh tail orders.events.dlt 5
curl -X DELETE http://localhost:8081/internal/simulator/fail-all
curl -X DELETE http://localhost:8081/internal/simulator/decline-all
```

### Инспекция Kafka (`infra/kafka/kafka-view.sh`)

Обёртка над официальными CLI (выполняются внутри контейнера
`mq-study-kafka`):

| Команда | Что показывает |
|---|---|
| `topics` | список топиков |
| `partitions [topic]` | партиции и лидеры |
| `offsets [topic]` | begin/end offset по партициям |
| `groups` | consumer-группы и lag |
| `group <group-id>` | кто какую партицию читает, committed offset |
| `tail <topic> [n]` | последние `n` сообщений (key + JSON) |
| `send <topic> <key> <json>` | вручную опубликовать запись |

### Тесты этапа 5

`KafkaIntegrationTest` (7 тестов; Testcontainers: PostgreSQL +
`apache/kafka:3.7.0`; order-service + payment-service в одной JVM, Kafka-режим):

| Тест | Что проверяет |
|---|---|
| `fullPath_orderCreatedPaymentPaymentCompleted_orderPaid` | полный путь: 201 `CREATED` → платёж `COMPLETED` в paymentdb → заказ `PAID`; оба топика не пусты |
| `sameOrderId_alwaysLandsInTheSamePartition` | 5 записей с одним `orderId` → **одна** партиция (порядок одного заказа) |
| `differentOrderIds_areSpreadAcrossPartitions` | 32 разных `orderId` → **≥2** партиции (параллелизм) |
| `twoConsumersInOneGroup_receiveDifferentPartitions` | 2 consumer'а в группе делят партиции: пересечения нет, вместе — все |
| `consumerRestart_continuesFromCommittedOffset` | прочитано 1-е + коммит → «перезапуск» → прочитано 2-е (не дубль, не пропуск) |
| `transientError_retriesThenGoesToDlt` | шлюз down → retry в памяти → DLT (`x-dl-reason=transient-…`), платёж `PENDING`, заказ `CREATED` |
| `nonRetryableError_goesToDltImmediately` | шлюз отклоняет → сразу DLT (`x-dl-reason=non-retryable`), платёж `FAILED`, заказ `CREATED` |

Без Docker-демона — **пропускаются** (как все интеграционные); unit-тесты
исполняются — сборка не падает.

### Ограничения этапа 5 (осознанно НЕ сделано — будет позже)

* **Retry в памяти блокирует партицию** на время backoff. Production —
  `@RetryableTopic` / внешние retry-топики + DLT (этап 7).
* **`inventory/notification/audit`** остались на RabbitMQ: Kafka-режим
  затрагивает только платёжный дубль (order + payment). Полная миграция
  всех сервисов на Kafka — вне этапа.
* **Kafka-транзакций / `@RetryableTopic` нет**: at-least-once +
  идемпотентность (этапы 3 и 6) достаточно для обучения.
* **Один узел, репликация 1** — без отказоустойчивости (KRaft + репликации —
  тема прод-операции, не обучения).
* **Transactional outbox** — реализован на этапе 7 (Kafka-режим): в этапе 5
  событие OrderCreated публиковалось после commit бизнес-транзакции
  (окно «commit OK — публикация потеряна»); теперь событие пишется в
  outbox в той же транзакции, что и заказ (см. «Этап 7»).

### Критерии завершения этапа 5

- [x] Kafka в `docker-compose.yml`: профиль `kafka`, официальный `apache/kafka:3.7.0` (KRaft, без ZooKeeper), порт 9092, volume `kafka_data`, healthcheck.
- [x] `infra/kafka/kafka-view.sh` — «простой UI»: topics/partitions/offsets/groups/group/tail/send.
- [x] `KafkaConstants` в `common`: 4 топика (`orders.events`, `payments.events`, `orders.events.dlt`, `payments.events.dlt`), consumer-группы, DLT-заголовки.
- [x] order-service: `KafkaAdmin` создаёт топики (single source of truth); `KafkaOrderEventPublisher` (OrderCreated/OrderPaid/OrderCancelled, key=orderId); `KafkaPaymentCompletedListener` (manual offset, retry/DLT); `KafkaDeadLetterListener`.
- [x] payment-service: `KafkaOrderCreatedListener` (manual offset, retry/DLT); `KafkaPaymentEventPublisher` (PaymentCompleted, key=orderId); `KafkaDeadLetterListener`; KafkaAdmin **отключён** (не создаёт топики).
- [x] **Коэкзистенция**: RabbitMQ — дефолт, Kafka — через профиль `kafka`; бёны транспорта `@ConditionalOnProperty` (`app.rabbitmq.enabled` / `app.kafka.enabled`), режимы взаимоисключающи.
- [x] **Manual offset** (`AckMode.MANUAL`, `auto.offset.reset=earliest`), **consumer groups**, **key=orderId → партиция**, **DLT** с заголовками причины.
- [x] **at-least-once** + идемпотентность (этап 3) = «практический exactly-once».
- [x] E2E `KafkaIntegrationTest` (Testcontainers Kafka, 7 тестов): полный путь; партиции по key; consumer groups; перезапуск с committed offset; transient→retry→DLT; non-retryable→DLT.
- [x] README: topic vs очередь, key/partition/offset/consumer group, semantics доставки, manual offset + DLT, сравнение RabbitMQ/Kafka, команды.
- [x] `mvn verify` зелёный (74 unit; 23 интеграционных — при наличии Docker).
- [x] Тег `stage-5`.

## Этап 6: идемпотентность — маркер eventId в одной транзакции с бизнес-операцией

Этап 5 дал **at-least-once** доставку: offset коммитится только после
успешной обработки, поэтому **красный** дубль сообщения — не сбой, а
рабочий режим Kafka. Задача этапа 6 — сделать так, чтобы дубль **не имел
побочных эффектов**: одно и то же eventId обрабатывается ровно один раз.

### Почему Kafka доставляет дубли (at-least-once — осознанный выбор)

Дубли рождаются там, где между «обработал» и «закоммитил offset» может
вставать крах:

```
consumer прочитал сообщение (offset=42)
  → обработал (платёж в БД)
  → [КРАХ / OOM / перезапуск / rebalance ДО acknowledge()]   ← окно
  → offset 42 так и не закоммичен
брокер: «consumer умер на offset 42» → доставляет offset 42 ещё раз
```

Почему именно **at-least-once**, а не at-most-once (коммит offset **до**
обработки): at-most-once **теряет** сообщения при том же крахе — для
платёжного сценария потеря `OrderCreated` (заказ не оплачен, клиент
ждал) хуже, чем дубль (который можно отловить). Потеря не детектируется,
дубль — детектируется по маркеру.

Почему **exactly-once «из коробки» — не универсальное решение**:
* Kafka-транзакции (EOS) атомарны **внутри Kafka**: producer'ы с одним
  transaction-id пишут в топик атомарно, consumer с
  `read_committed` + транзакционным коммитом offset'ов читает ровно
  один раз. Но наш побочный эффект — **запись в PostgreSQL и вызов
  платёжного шлюза**, а не запись в Kafka. Брокер не может откатить
  чужую БД: «exactly-once» на границе «Kafka → внешний мир» всё равно
  собирается из at-least-once + идемпотентности на consumer'е.
* EOS требует от producer'а `transactional.id`, `initTransactions()`,
  а от consumer'а — транзакционный коммит offset'ов в той же
  Kafka-транзакции — это более строгие требования к настройкам и
  производительности (и всё равно не покрывает side effects вне Kafka).
* Для обучения важнее понять **механизм**, а не включить фичу:
  идемпотентность consumer'а нужна в любом случае (ретрансмиссии
  происходят и в EOS-сценариях на границе с внешними системами).

Итог: **at-least-once + идемпотентность = «практический exactly-once»**
для бизнес-операций (та же формулировка, что в этапе 5, — теперь она
накрывает не только повтор `OrderCreated`, но и любое событие).

### Idempotency key: eventId (а не orderId)

`eventId` — UUID, который **producer создаёт один раз** при формировании
события (`OrderCreatedEvent.forOrder` / `PaymentCompletedEvent.forPayment`)
и который **едет в самом сообщении**. Это и есть idempotency key:
* одно и то же eventId в N разных доставках = **одно** событие,
  доставленное N раз;
* два разных события (производитель переотправил заказ с новым
  eventId) — разные key: их защищают уже **business**-ограничения
  (unique `payments.order_id`, статусные переходы) — см. ниже.

Маркеры — отдельные таблицы в БД каждого consumer'а (Flyway-миграции):

| Сервис | Таблица | Маркирует |
|---|---|---|
| order-service | `processed_payment_events` (`V3`) | обработанные `PaymentCompleted` (event_id PK, order_id, payment_id, processed_at) |
| payment-service | `processed_order_events` (`V2`) | обработанные `OrderCreated` (event_id PK, order_id, payment_id nullable, processed_at) |

`event_id PRIMARY KEY` — это и есть **unique-ограничение на idempotency
key**: БД физически не даст вставить второй маркер с тем же eventId.
`payment_id` nullable в payment-таблице: маркер вставляется **до**
платёжной операции (когда платёж ещё не создан), и дописывается в той
же транзакции.

### Три уровня идемпотентности (и чем они отличаются)

| Уровень | Что защищает | Как | Когда срабатывает |
|---|---|---|---|
| **Consumer-level** | «это сообщение я уже видел» | маркер `eventId` в `processed_*_events` + `existsByEventId()` (быстрый путь) | redelivery **того же** события (тот же eventId) |
| **Business-level** | «бизнес-состояние уже достигнуто» | unique `payments.order_id` (этап 1), `markPaid` no-op для не-CREATED (этап 4), повтор PENDING-платёжа добирается, а не дублируется | повторное событие с **новым** eventId, но тем же orderId; гонки «новый eventId, тот же orderId» |
| **DB-level (unique constraint)** | «физически второго маркера/платёжа не будет» | `PRIMARY KEY (event_id)`, `UNIQUE (order_id)` | **конкурентная** гонка: две доставки одного eventId обрабатываются параллельно |

Ключевая мысль: `existsByEventId()` — это **оптимизация и логирование**
(«DUPLICATE … skipping»), а не гарантия. Гарантия — unique-ограничение:
проверка `SELECT` и вставка маркера могут «разойтись» во времени
(две параллельные доставки обе увидят `false`), и только БД разрешает
гонку — один INSERT закоммитится, второй получит `unique_violation`.

### Почему «проверить маркер вне транзакции» недостаточно

Наивная схема (без единой транзакции):

```
1. if (existsByEventId(eventId)) return;   // проверка
2. [бизнес-операция, commit]                // платёж / PAID
3. insert маркер (commit)                   // «я обработал»
```

Окна, в которых она ломается:
* **крах между 2 и 3**: платёж закоммичен, маркера нет → redelivery
  проходит проверку из п.1 заново → **второй** платёж (business-level
  уберёт дубль по order_id, но `OrderPaid` в order-service будет
  опубликован дважды — маркер именно этого события не записан);
* **крах между 1 и 2**: ничего не закоммичено — событие потеряно
  «из учёта», хотя доставлено (переработается с нуля — терпимо, но
  это уже не идемпотентность, а повезло);
* **две параллельные доставки**: обе делают п.1, обе получают `false`,
  обе делают п.2.

Правильная схема (этап 6): **маркер и бизнес-операция — в одной
транзакции**. Тогда:
* commit → маркер **и** операция видны всем атомарно;
* крах/откат в любой момент между ними → **ни** маркера, **ни**
  операции — redelivery перерабатывает событие **с нуля** (нет ни
  потери, ни «половины»);
* гонка: маркер вставляется **до** бизнес-операции, и
  unique-ограничение на `event_id` бьёт второго **до** вызова
  платёжного шлюза / смены статуса (а не на финальном коммите).

### Как это выглядит в коде

**order-service — `OrderService.handlePaymentCompleted`** (одна `@Transactional`):

```
1. existsByEventId(eventId)?  → log DUPLICATE, return          (consumer-level)
2. faultSimulator.trip(BEFORE_MARKER)                          (учебный сбой)
3. save(ProcessedPaymentEvent.of(event)) + flush()
     catch DataIntegrityViolation → markRollbackOnly, log, return  (DB-level, гонка)
4. faultSimulator.trip(AFTER_MARKER)
5. order: CREATED → PAID (markPaid + save)                     (business-level: no-op иначе)
6. publishOrderPaid(...)   (publisher confirms, этап 3)
```

**payment-service — `PaymentService.processOrderCreated`**
(`@Transactional(noRollbackFor = NonRetryableException.class)`):

```
1. existsByEventId(eventId)?  → log DUPLICATE, return null
2. trip(BEFORE_MARKER)
3. save(marker) + flush()
     catch DataIntegrityViolation → markRollbackOnly, return null     (гонка по eventId)
4. trip(AFTER_MARKER)
5. findByOrderId:
     - COMPLETED/FAILED  → return null (business-level: no re-publish)
     - PENDING           → добираем тот же платёж (не дубль)
     - нет               → save(Payment.start(...)) + flush()
           catch DataIntegrityViolation → markRollbackOnly, return null (гонка по order_id)
6. completeGateway: шлюз OK → COMPLETED; decline → FAILED + NonRetryable;
   down → TransientException (вся транзакция откатится — ни платёжа, ни маркера)
```

Два обязательных момента:
* **`flush()` после вставки маркера/платёжа.** `event_id` — назначаемый
  `@Id` (UUID), поэтому без явного flush Hibernate выполнит INSERT только
  на commit — и unique-конфликт в гонке всплыл бы **после** метода
  (на коммите), наружу, как unexpected-ошибка. Явный flush переводит
  INSERT в «сейчас, внутри метода», и `catch (DataIntegrityViolation)`
  работает как задумано.
* **`markRollbackOnly()` в catch гонки.** Hibernate-сессия после
  unique_violation отравлена: дальше в ней JPA-операции делать нельзя.
  Мы помечаем транзакцию rollback-only и **возвращаемся** (skip), ничего
  не сохраняя. Проигравший гонку не бросает исключение наружу —
  listener ack'ит сообщение как обработанное

 (обработало победитель).

### Учебный симулятор сбоев consumer'а

`ConsumerFaultSimulator` (+ `ConsumerFaultSimulatorController`) в **обоих**
сервисах: one-shot «крах» в одной из двух точек **внутри** транзакции
обработки события. Это позволяет проверить аргумент об атомарности без
настоящего убийства процесса:

| Endpoint (order :8080 / payment :8081) | Точка сбоя |
|---|---|
| `POST /internal/simulator/fault/before-marker` | между получением события и сохранением маркера |
| `POST /internal/simulator/fault/after-marker` | между сохранением маркера (INSERT уже в БД, не закоммичен) и бизнес-операцией |
| `DELETE /internal/simulator/fault/{point}` | снять |

Сбой одноразовый: срабатывает один раз, сам снимается, и следующая
in-memory retry (этап 5) проходит успешно. `TransientException` →
транзакция откатывается → в БД не остаётся **ни** маркера, **ни**
бизнес-операции — ровно то, что доказывает «окон» между ними не существует.

### Тесты этапа 6

**Unit (Mockito; rollback не моделируется — только порядок операций):**
* `OrderServiceTest` (18 тестов, +4): дубликат eventId → skip + лог
  «DUPLICATE»; unique_violation на маркере → skip без побочных эффектов;
  сбой before-marker → TransientException, one-shot, повтор проходит;
  сбой after-marker → маркер вставлялся, бизнес-операция — нет.
* `PaymentServiceTest` (17 тестов, +6): дубликат eventId → null без
  прикосновения к платежам + лог; гонка на маркере → skip; гонка на
  `order_id` (новый eventId, тот же orderId) → skip; сбой before/after
  marker (one-shot).

**Интеграция (Testcontainers: PostgreSQL + Kafka + реальный payment-service
в одной JVM) — `IdempotencyIntegrationTest`, 8 тестов:**

| Тест | Что доказывает |
|---|---|
| `singleOrderCreated_processedExactlyOnce` | 1 событие → 1 Payment (COMPLETED), 1 маркер, 1 PaymentCompleted в топике |
| `threeIdenticalOrderCreated_singlePayment_singleMarker_noDlt` | 3 идентичных доставки → всё ещё 1 Payment/маркер/событие, DLT пусто |
| `singlePaymentCompleted_orderPaidExactlyOnce` | 1 PaymentCompleted → PAID, 1 OrderPaid, по 1 маркеру в обеих БД |
| `threeIdenticalPaymentCompleted_noSideEffects` | 3 дубля (оригинал дочитан из топика и отправлен заново) → 0 побочных эффектов |
| `faultBeforeMarker_eventNotLost_processedOnRetry` | сбой до маркера → событие **не потеряно** (retry обработал), DLT пусто |
| `faultAfterMarker_noInconsistentState` | сбой после маркера → маркер и платёж либо оба есть, либо оба нет (1 транзакция) |
| `concurrentIdenticalOrderCreated_singlePayment_singleMarker` | 2 потока, 1 eventId, **реальное** PG-unique: 1 Payment, 1 маркер, 1 шлюз |
| `concurrentIdenticalPaymentCompleted_orderPaidExactlyOnce` | 2 потока, 1 eventId: PAID, 1 маркер, 1 OrderPaid |

Конкурентные тесты вызывают сервисы **напрямую** из двух потоков:
unit-мок не способен смоделировать блокировку PostgreSQL на unique-индексе
(второй INSERT ждёт commit первой транзакции) — это проверяется только
на реальной БД. Без Docker-демона класс **пропускается** (как и все
интеграционные).

### Проверка руками (Kafka-режим)

```bash
docker compose --profile postgres --profile kafka up -d
# order-service (:8080) и payment-service (:8081) — в Kafka-режиме
# (app.kafka.enabled=true, app.rabbitmq.enabled=false — см. «Запуск»)

# 1. happy path: дублей нет — маркеры по одному
curl -s -XPOST localhost:8080/api/orders -H 'Content-Type: application/json' \
     -d '{"customerId":"c1","amount":"100"}'
#   → заказ PAID через 1-2s
docker compose exec postgres psql -U app -d paymentdb \
     -c 'select event_id, order_id, payment_id from processed_order_events;'
docker compose exec postgres psql -U app -d orderdb \
     -c 'select event_id, order_id, payment_id from processed_payment_events;'
#   → по одной строке

# 2. сбой «после маркера» (payment-service): первая попытка падает после
#    INSERT маркера, retry перерабатывает — маркер и платёж по одному, DLT пусто
curl -s -XPOST localhost:8081/internal/simulator/fault/after-marker
curl -s -XPOST localhost:8080/api/orders -H 'Content-Type: application/json' \
     -d '{"customerId":"c2","amount":"200"}'
#   → лог payment-service: ERROR Simulated fault triggered at AFTER_MARKER
#   → через ~0.6s заказ PAID, в processed_order_events ровно 1 строка
curl -s -XDELETE localhost:8081/internal/simulator/fault/after-marker

# 3. дубль «в лоб» (Kafka): отправить то же событие ещё раз
./infra/kafka/kafka-view.sh tail orders.events 5      # взять key и value
./infra/kafka/kafka-view.sh send orders.events <key> '<value-из-топика>'
#   → лог payment-service: INFO DUPLICATE OrderCreated (eventId=…): skipping
#   → в payments всё ещё одна строка, DLT пусто
```

### Ограничения этапа 6 (осознанно НЕ сделано — будет позже)

* **OrderPaid публикуется внутри tx** (publisher confirm в одной
  транзакции с БД): теоретическое окно «событие в Kafka, БД откатилась»
  закрывается **transactional outbox** (этап 7).
* **Маркеры не чистятся** (таблицы растут). Для обучения OK; в
  production — TTL/архивация по `processed_at` (событие старше N дней
  уже не доставится — retention topic ограничен).
* **Unit-мок не моделирует rollback**: атомарность «маркер + операция»
  проверяют только интеграционные тесты (реальная БД) — это осознанно:
  сымитировать откат в Mockito нельзя честно.
* **Гонка возможна только при параллельной обработке** одного eventId
  (в Kafka-пути одно сообщение читает один consumer, поэтому на практике
  до unique-ограничения доходит в основном при scale-out consumer'ов или
  прямых вызовах — оба случая покрыты тестами).

### Критерии завершения этапа 6

- [x] order-service: `PaymentCompleted` → обработанные eventId хранятся в `processed_payment_events` (unique), обработка и маркер — в одной транзакции; дубликат логируется и пропускается.
- [x] payment-service: `OrderCreated` → обработанные eventId в `processed_order_events`; второго `Payment` на одно eventId (и на один orderId) нет; атомарность — одна транзакция.
- [x] README: почему Kafka даёт дубли, почему at-least-once, почему exactly-once — не универсальное решение, как idempotency key защищает, почему «проверка маркера вне транзакции» недостаточно; три уровня идемпотентности (consumer / business / DB-unique).
- [x] Тесты: 1 событие → 1 обработка; 3 дубля OrderCreated → 1 Payment; 1 PaymentCompleted → 1 смена статуса; 3 дубля PaymentCompleted → без побочных эффектов; сбой до маркера → без потери; сбой после маркера → без некорректного состояния; конкурентные дубли → без дублей (8 интеграционных + 10 новых unit).
- [x] `mvn verify` зелёный; интеграционные (Testcontainers) — при наличии Docker.
- [x] Тег `stage-6`.

---

## Этап 7: transactional outbox — событие живёт в одной транзакции с бизнес-данными

**Проблема, которую закрывает этап:** запись «заказ в PostgreSQL» и факт
«событие OrderCreated ушло (и обязано уйти) в Kafka» — это две
независимые системы хранения. Распределённой транзакции «PostgreSQL +
Kafka» в проекте нет (и не будет — 2PC между БД и брокером это
сложность, лок на брокере и отдельный SPOF). Поэтому «двойной разъезд»
возможен, и нужно решить, как он проявляется.

### Почему «просто опубликовать событие» — не работает (dual write)

Рассмотрим, что случается с заказом и событием `OrderCreated`, если
опубликовать событие «как получится»:

| Вариант | Что ломается |
|---|---|
| Публикация **до commit** бизнес-транзакции | Транзакция откатилась, а событие уже в топике — consumer получает «фантом» про несуществующий заказ |
| Публикация **внутри** транзакции (broker call в `@Transactional`) | Тот же фантом при откате + broker call тянет БД-транзакцию: сеть, acks=all, ретраи producer'а держат соединение и локи |
| Публикация **после commit** (так работали этапы 3/5 в Kafka-режиме) | Commit прошёл, дальше крах / broker недоступен / процесс убит — **заказ в БД есть, события нет**. Publisher confirms (этап 3) сужают окно («создал future — не дождались ack»), но не закрывают: между commit и ack всё ещё может быть крах. А REST уже вернул 500 — клиент видит расхождение явно |

Во всех трёх случаях корень один: **решение «сделать заказ» и решение
«событие доставлено» принимаются в разных системах, а согласовать их
нечем**.

### Transactional outbox: одна транзакция вместо двух решений

Паттерн: событие **не публикуем**, а **пишем как запись в таблицу
`outbox` той же PostgreSQL, в той же транзакции, что и бизнес-данные**:

```
POST /api/orders
  └─ @Transactional (ОДНА транзакция PostgreSQL):
       INSERT INTO orders (...)
       INSERT INTO outbox (aggregate_type='Order', aggregate_id=orderId,
                           event_type='ORDER_CREATED', payload=<JSON события
                           с eventId>, status='PENDING')
     COMMIT  ← «заказ создан» и «событие существует и обязано уйти»
               закоммичены АТОМАРНО — это уже не dual write, а одна запись

OutboxRelay (отдельный фоновый компонент, scheduled):
  1. SELECT ... FROM outbox WHERE status='PENDING'
        AND (next_retry_at IS NULL OR next_retry_at <= now())
        ORDER BY id          -- хронология (identity)
     LIMIT batch
  2. по каждой записи:
       publish в orders.events (key = orderId, acks=all)
       ── broker подтвердил ──► UPDATE outbox SET status='PROCESSED',
                                 processed_at=now()   (своя транзакция)
       ── broker НЕ подтвердил ──► retry_count++,
                                 next_retry_at = now + base*2^attempt
                                 (после max-retries — status='FAILED',
                                  запись ОСТАЁТСЯ в таблице)
```

Ключевое: **консистентность «данные + событие» гарантирует одна БД-
транзакция, а «доставка события» — отдельная задача relay с retry и
backoff**. Систем с независимым решением стало одна (PostgreSQL);
Kafka для outbox — просто «почта», в которую relay кладёт уже
закоммиченное событие.

#### Сводка окон (куда ни ударь — рассинхрона нет)

| Момент краха | Что в БД | Что в Kafka | Итог |
|---|---|---|---|
| до COMMIT бизнес-транзакции | ни заказа, ни outbox-записи (откат) | пусто | чисто: заказа нет, события нет |
| после COMMIT, до работы relay | заказ + outbox PENDING | пусто | запись доживёт: relay (после рестарта) опубликует — **событие не теряется** |
| после публикации, до пометки PROCESSED | outbox ещё PENDING | **2 записи** (relay повторит) | at-least-once: дубль с тем же `eventId` consumer гасит маркером (этап 6) |
| broker недоступен | outbox PENDING, `retry_count++` (backoff) | пусто | после восстановления брокера relay догоняет |

### Что делает relay (и что — нет)

`OutboxRelay` (order-service, Kafka-режим):

- **poll** каждые `app.outbox.poll-interval` (дефолт 500ms), батч
  `app.outbox.batch-size` записей, **в порядке `id`** (identity =
  хронология): события одного заказа уходят в топик в том порядке, в
  каком произошли;
- **publish с ожиданием подтверждения** (acks=all, этап 3): «опубликовано»
  только если broker подтвердил. Без подтверждения — НЕ помечаем;
- **retry с exponential backoff**: `next_retry_at = now + base * 2^attempt`
  (`app.outbox.backoff-base`, дефолт 1s → 1s, 2s, 4s, ...);
- **FAILED** после `app.outbox.max-retries` неудачных попыток: запись НЕ
  удаляется — это явный сигнал «событие требует внимания» (инспекция,
  ручной повтор, алерт — в проде; в учебном — просто строка в таблице);
- **неисправимый payload** (битый JSON / неизвестный тип) — сразу FAILED
  без публикации, батч продолжает (relay не застревает);
- **transient-сбой публикацией останавливает батч**: более новые события
  (включая другие заказы) ждут, пока устроится старшая запись — порядок
  по ключу не нарушается (осознанное упрощение: остановка глобальная,
  см. «Ограничения»).

Relay **не** знает о бизнес-смысле событий: он десериализует payload в
тип из `event_type` и зовёт порт `OrderEventSender`. В брокер от
order-service ходит **только** relay — бизнес-транзакция broker call не
содержит (проверь: `OrderService` -> `OrderEventPublisher` ->
`OutboxOrderEventPublisher` -> `INSERT INTO outbox`).

### Почему доставка outbox-путьем — at-least-once (и почему это ок)

Окно «broker подтвердил, а пометку PROCESSED не закоммитил» (крах,
сбой) outbox **не закрывает** — и закрывать его без
broker-side транзакций (Kafka transactions, `transactional.id`) нельзя:
«publish + mark» в двух системах. Поэтому outbox гарантирует
**at-least-once**: запись может уйти в топик **дважды** (одинаковый
`eventId`, одинаковые байты).

Это не баг — это **требование** к consumer'ам: идемпотентность по
`eventId` (этап 6). Связка:

```
outbox (этап 7)  : событие НЕ теряется, может дублироваться
consumer (этап 6): дубликат по eventId пропускается (маркер + unique)
──────────────────────────────────────────────────────────────
итог             : «эффективно ровно один раз» (effectively-once)
```

Именно поэтому этап 6 (идемпотентность) — **обязательная** часть
этапа 7, а не независимая тема: без маркера eventId републикация relay
создала бы второй платёж / вторую смену статуса.

### Что изменилось в коде (Kafka-режим)

- **`V4__outbox.sql`** — таблица `outbox` (id BIGINT identity,
  aggregate_type, aggregate_id, event_type, payload, created_at,
  processed_at, retry_count, status, next_retry_at) + частичный индекс
  на PENDING-записи.
- **`OutboxEntry` / `OutboxEventType` / `OutboxStatus` /
  `OutboxEntryRepository`** — сущность, типы, статусы, выбор
  publishable-записей.
- **`OutboxOrderEventPublisher`** — реализация
  `OrderEventPublisher` при `app.kafka.enabled=true`: вместо вызова
  брокера делает `INSERT INTO outbox` в текущей (REQUIRED)
  бизнес-транзакции.
- **`KafkaOrderEventPublisher`** — теперь реализует новый порт
  `OrderEventSender` и вызывается **только relay** (blocking send с
  ожиданием acks).
- **`OutboxRelay`** — `@Scheduled` poll/publish/mark (описан выше).
- **`OutboxProperties`** (`app.outbox.*`), `@EnableScheduling` в
  `OrderApplication`.
- **`OutboxFaultSimulator` + `/internal/outbox/**`** — учебные «крахи»:
  `after-order-save` (сбой в бизнес-транзакции между заказом и outbox),
  `after-publish` (сбой в relay между публикацией и пометкой),
  `relay/pause` (relay «умер» после commit).
- **`OrderService`** — в `createOrder` точка учебного сбоя
  `AFTER_ORDER_SAVE` между `repository.save(order)` и записью события
  (в Rabbit-режиме — та же точка, откатывает транзакцию).
- **Баг, найденный и исправленный на этом этапе:** бён `MqProperties`
  регистрировался только в `RabbitConfig` — в Kafka-режиме
  (`app.rabbitmq.enabled=false`) контекст order-service и payment-service
  **не поднимался** (`KafkaOrderEventPublisher`/Kafka-listener'ы требуют
  MqProperties). Теперь `MqProperties` (+ `OutboxProperties`)
  регистрируются в `KafkaConfig` обоих сервисов; регрессийный тест
  `KafkaModeContextSmokeTest` (без Docker) страхует это.

RabbitMQ-режим (дефолт) **не изменился**: события публикует publisher
этапа 3 (publisher confirms) — окно «commit OK, публикация потеряна»
там осознанно остаётся (паттерн транспорта-агностичен и применим к
Rabbit-режиму так же; в учебном проекте outbox накрывает Kafka-путь,
который и есть «основной» с этапа 5).

### Тесты этапа 7

| Сценарий (требование этапа) | Где покрыт |
|---|---|
| Order + запись outbox в одной транзакции | `OutboxIntegrationTest.createOrder_savesOrderAndOutboxRowAtomically` (E2E: REST 201 → заказ и outbox-строка на месте, payload с eventId) |
| Сбой «после заказа, до outbox» → откат обоих | там же (one-shot сбой `after-order-save` → REST 500, ни заказа, ни outbox-записи) + unit `OrderServiceTest.createOrder_faultAfterOrderSave_...` |
| Relay публикует событие из outbox в Kafka | `OutboxIntegrationTest.relay_publishesOrderCreatedToKafka` (E2E: 201 → запись в `orders.events` только после relay; платёж до COMPLETED) |
| Пометка PROCESSED после подтверждения брокера | `OutboxIntegrationTest.outboxEntry_markedProcessedAfterKafkaAck` (E2E: status=PROCESSED, processed_at, retry_count=0) + unit `OutboxRelayTest.publishableEntry_publishedAndMarkedProcessed` |
| Kafka недоступен → событие не теряется, retry+backoff, после восстановления — опубликовано | `OutboxIntegrationTest.kafkaDown_eventNotLost_republishedAfterRecovery` (E2E: `KAFKA.stop()` → REST 201, retry_count растёт, status PENDING; `KAFKA.start()` → заказ PAID, запись PROCESSED) + unit `OutboxRelayTest.transientPublishFailure_...`, `secondFailure_backoffDoubles`, `retriesExhausted_markFailed` |
| Репликация (сбой между publish и mark) → consumer идемпотентен | `OutboxIntegrationTest.crashAfterPublish_beforeMarked_republishes_consumerSkipsDuplicate` (E2E: **2 записи** в топике с тем же eventId; 1 Payment, 1 маркер, 1 PaymentCompleted, DLT пусто) + unit `OutboxRelayTest.afterPublishFault_eventRepublished_notMarkedOnFirstPass` |
| Сбой «между outbox-save и публикацией» (relay «умер») → без потерь | `OutboxIntegrationTest.relayPaused_eventAccumulatesInTable_publishedAfterResume` (E2E: pause → событие копится PENDING, в топике пусто; resume → PAID) |
| Повреждённый payload / порядок батча / pause | unit: `corruptPayload_markFailedWithoutPublishing_batchContinues`, `transientPublishFailure_...StopsBatch`, `pausedRelay_doesNothing`, `nextRetryInFuture_skipped`, `alreadyProcessedEntry_skipped` |

Локальный прогон (без Docker): `mvn test` — 136 тестов, 0 падений
(41 Testcontainers-тест пропускается без Docker-демона). E2E из
`OutboxIntegrationTest` поднимает реальные PostgreSQL + Kafka +
payment-service.

### Проверка руками (Kafka-режим)

```bash
docker compose --profile kafka up -d
# терминал 1: order-service (kafka-профиль) + payment-service (kafka-профиль)

# 1) обычный заказ: outbox-запись появляется и становится PROCESSED
curl -s -X POST localhost:8080/api/orders -H 'Content-Type: application/json' \
     -d '{"customerId":"c1","amount":"100.00"}'
docker compose exec postgres psql -U app -d orderdb \
  -c "SELECT id, event_type, status, retry_count, processed_at IS NOT NULL AS has_ts FROM outbox ORDER BY id DESC LIMIT 5;"

# 2) relay «умер» после commit: события копятся, после resume уходят
curl -s -X POST localhost:8080/internal/outbox/relay/pause -o /dev/null -w '%{http_code}\n'   # 204
curl -s -X POST localhost:8080/api/orders -H 'Content-Type: application/json' -d '{"customerId":"c2","amount":"200.00"}'
# (в топике orders.events записи ещё нет; в outbox — PENDING)
curl -s -X DELETE localhost:8080/internal/outbox/relay/pause -o /dev/null -w '%{http_code}\n' # 204
./infra/kafka/kafka-view.sh tail orders.events   # OrderCreated дошёл

# 3) «краш» после публикации: репликация + идемпотентность consumer'а
curl -s -X POST localhost:8080/internal/outbox/fault/after-publish -o /dev/null -w '%{http_code}\n' # 204
curl -s -X POST localhost:8080/api/orders -H 'Content-Type: application/json' -d '{"customerId":"c3","amount":"300.00"}'
./infra/kafka/kafka-view.sh tail orders.events   # OrderCreated с одним eventId — ДВАЖДЫ
./infra/kafka/kafka-view.sh tail payments.events # PaymentCompleted — ОДИН раз (дубль проглочен)
docker compose exec postgres psql -U app -d paymentdb \
  -c "SELECT count(*) FROM payments; SELECT count(*) FROM processed_order_events;"
```

### Ограничения этапа 7 (осознанно НЕ сделано — будет позже)

* **Polling, а не push**: событие «уходит» с задержкой до
  `poll-interval` (500ms). Альтернатива — CDC (Debezium) на WAL —
  вне учебного проекта.
* **Один relay, без leases**: несколько инстансов order-service будут
  публиковать одни и те же записи (consumer идемпотентен — не катастрофа,
  но лишние дубли). Для scale-out — `SELECT ... FOR UPDATE SKIP LOCKED`
  (захват строк) или внешний оркестратор.
* **Глобальная остановка батча**: transient-сбой на одной записи
  останавливает relay для ВСЕХ заказов (простота > хитрые per-key
  очереди).
* **FAILED без автоповтора**: запись остаётся для инспекции; «взять
  FAILED и повторить» — ручная операция (или отдельный job).
* **RabbitMQ-режим без outbox** (см. выше) — осознанно.
* **Kafka-транзакций** (`transactional.id`, read-your-writes) по-прежнему
  нет: at-least-once + идемпотентность достаточно (этапы 3/6/7).

### Критерии завершения этапа 7

- [x] Таблица `outbox` со всеми полями (id, aggregate_type, aggregate_id,
      event_type, payload, created_at, processed_at, retry_count, status)
      (+ next_retry_at для backoff) — миграция `V4__outbox.sql`.
- [x] `POST /api/orders` (Kafka-режим): `Order` и запись outbox — в одной
      PostgreSQL-транзакции; прямой публикации из бизнес-транзакции нет
      (реализация `OrderEventPublisher` пишет в outbox).
- [x] Отдельный relay: читает PENDING (в хронологическом порядке),
      публикует в `orders.events` (key=orderId, acks=all), помечает
      PROCESSED после подтверждения брокера.
- [x] Sibling-faults: retry с exponential backoff (`retry_count++`,
      `next_retry_at`), FAILED после `max-retries` (запись остаётся),
      повреждённый payload — FAILED без публикации, transient-сбой
      останавливает батч.
- [x] Идемпотентность consumer'а по eventId (этап 6) гасит дубли
      републикации (E2E: 2 записи в топике → 1 Payment, 1 маркер, 1
      PaymentCompleted, DLT пусто).
- [x] Тесты: unit (publisher→outbox, relay: publish/mark/retry/backoff/
      FAILED/pause/corrupt-payload/batch-order) + E2E `OutboxIntegrationTest`
      (атомарность, relay-публикация, PROCESSED, Kafka-down → не потеря,
      pause → копится → публикуется, сбой publish/mark → репликация +
      идемпотентность) + регрессийный `KafkaModeContextSmokeTest`.
- [x] README: dual write, publish-after-commit, outbox, роль relay,
      at-least-once + идемпотентность consumer'а, проверка руками.
- [x] Найден и исправлен баг этапа 5: `MqProperties` не регистрировался
      в Kafka-режиме (контекст не поднимался) — `KafkaConfig` обоих
      сервисов + регрессийный тест.

## Этап 8: saga с компенсациями — заказ, платёж, товар

### Что такое saga

**Saga** — это способ согласовать бизнес-процесс, который распят по нескольким
сервисам и их БД, БЕЗ распределённой транзакции. Saga = последовательность
**локальных транзакций** (каждый сервис меняет только свою БД и публикует
событие) + **компенсирующие действия** (отмотка уже выполненного, если что-то
сломалось).

Классический пример — наш: чтобы подтвердить заказ, нужно (1) создать заказ
(order-service), (2) удержать деньги (payment-service), (3) зарезервировать
товар (inventory-service). Ни одна БД не знает о других. Если на шаге 3 товара
нет — нужно вернуть деньги на шаге 2 и отменить заказ. Это и есть
компенсация.

### Почему saga — это НЕ распределённая транзакция

| | Распределённая транзакция (2PC) | Saga |
|---|---|---|
| Атомарность | «всё или ничего» через 2-phase commit | нет атомарности: каждый шаг — отдельная локальная транзакция |
| Промежуточное состояние | его нет (внешние видят результат целиком) | ЕСТЬ: после шага 2 деньги удержаны, а товара ещё нет |
| Что делать при сбое | откатить всё (abort) | **компенсировать**: выполнить обратные действия |
| Координатор | транзакционный менеджер блокирует ресурсы | нет (choreography) — сервисы реагируют на события |
| Блокировки | да, пока транзакция жива | нет — сервисы свободны между шагами |

Следствие: saga **должна быть спроектирована на промежуточные состояния** —
каждый сервис обязан уметь и «добрать», и «откатить» свой шаг
(идемпотентность + компенсация), потому что наблюдатель (клиент, другой
сервис) может увидеть состояние «заказ есть, деньги удержаны, товара нет».
Это нормально — оно **конечное** и **устранимое** компенсацией.

### Orchestration vs choreography — и почему мы выбрали choreography

- **Orchestration** — есть центральный координатор (saga-оркестратор), который
  говорит каждому сервису, что делать дальше («оплати», «резервируй»,
  «отмени»). Плюсы: весь сценарий виден в одном месте, легко читать.
  Минусы: координатор — единая точка отказа и узкое место; он должен знать
  протоколы всех участников; добавить участника = менять координатора.
- **Choreography** — координатора нет. Каждый сервис **реагирует на события**,
  которые слышит, и публикует свои. Следующий шаг «вырастает» из
  предыдущего события. Плюсы: сервисы независимы (новый участник = новый
  consumer, никого переписывать не надо), нет единой точки отказа. Минусы:
  сценарий «размазан» по сервисам, его нужно собирать в голове по
  событийной схеме.

**Мы выбрали choreography** — это естественное продолжение событийной
архитектуры проекта (этапы 2-7): участники уже общаются только событиями,
Kafka даёт порядок внутри заказа (key=orderId), а идемпотентность (этап 6)
уже гарантирует, что дубли событий безопасны. Ценой стала необходимость
держать событийную схему (ниже) в README — это и есть «документация
оркестрации».

### Событийная схема (choreography)

Успешный сценарий:

```
order-service            Kafka                payment-service         inventory-service
      |                     |                        |                        |
      | POST /api/orders    |                        |                        |
      |  Order: CREATED     |                        |                        |
      |  + outbox           |                        |                        |
      |-- OrderCreated ---->| (orders.events)        |                        |
      |  key=orderId        |------------------------>|                        |
      |                     |                        | платёж COMPLETED       |
      |                     |     PaymentCompleted --| (paymentdb)            |
      |                     | (payments.events,      |                        |
      |                     |  key=orderId)          |                        |
      |  [orders-group]     |                [inventory-group]                |
      |                     |                        |                        |
      | Order: PAID         |                        | PaymentCompleted       |
      |                     |                        |  резерв товара:        |
      |                     |                        |  RESERVED,             |
      |                     |                        |  inventory_items:      |
      |                     |                        |  available-qty,        |
      |                     |                        |  reserved+qty          |
      |                     |    InventoryReserved ---|                        |
      |                     | (inventory.events,     |                        |
      |                     |  key=orderId)          |                        |
      |  [orders-inventory-group]                    |                        |
      |                     |                        |                        |
      | Order: CONFIRMED    |                        |                        |
      v                     v                        v                        v
saga завершена: заказ подтверждён, деньги удержаны, товар зарезервирован
```

Сценарий компенсации (товара нет):

```
... до PaymentCompleted / PAID — то же самое ...

inventory-service: резерв невозможен (нет товара / мало остатка / симулятор)
  Reservation: FAILED -> InventoryFailed (inventory.events, key=orderId)
        |
        v
order-service: Order PAID -> CANCELLING + OrderCancelled (outbox -> orders.events)
        |
        v
payment-service: Payment COMPLETED -> REFUNDED (возврат)
        + PaymentRefunded (payments.events, key=orderId)
        |
        v
order-service: Order CANCELLING -> CANCELLED
  saga завершена компенсацией: деньги возвращены, товар не тронут
```

Отдельная ветка: `InventoryFailed`, когда платёж ещё не прошёл
(заказ в `CREATED`) — компенсировать нечего, заказ сразу `FAILED`
(+ событие `OrderFailed` для аудита/уведомлений).

### Состояния

Заказ (`orders.status`):

```
CREATED --PaymentCompleted--> PAID --InventoryReserved--> CONFIRMED   (успех)
   |                            |
   | InventoryFailed            | InventoryFailed
   | (сбой до оплаты)           v
   |                       CANCELLING --PaymentRefunded--> CANCELLED (компенсация)
   v
FAILED
```

Платёж (`payments.status`): `PENDING -> COMPLETED`, `COMPLETED -> REFUNDED`
(компенсация), `PENDING -> FAILED` (шлюз отклонил).

Резерв (`reservations.status`): `RESERVED` (успех), `RELEASED` (товар
освобождён), `FAILED` (не удалось зарезервировать; `failure_reason` — почему).

Товар (`inventory_items`): `available_quantity` / `reserved_quantity`,
`@Version` (optimistic lock) — параллельные резервы одного товара не
перепродают: проигравший UPDATE получает `OptimisticLockException`
(transient -> bounded retry в listener'е).

### Компенсирующие действия (что именно «откатывает»)

| Событие, вызвавшее сбой | Компенсация | Кого касается |
|---|---|---|
| `InventoryFailed` при `PAID` | возврат денег: `COMPLETED -> REFUNDED` | payment-service |
| `InventoryFailed` при `CREATED` | возвращать нечего — просто `FAILED` | order-service |

Важные свойства:

- **Компенсация — это действие, а не откат.** Платёжный шлюз не умеет
  «отменить» удержание; он умеет сделать **возврат** — новое, осмысленное
  действие со своим событием (`PaymentRefunded`).
- **Компенсация не теряется при сбое.** Маркер eventId + refund — в одной
  транзакции (механика этапа 6): сбой между ними откатывает оба, и
  redelivery повторит компенсацию с нуля.
- **Повтор компенсации безопасен.** Дубликат `OrderCancelled` (тот же
  eventId) не возвращает деньги второй раз (маркер), а платёж уже
  `REFUNDED` — статусная защита тоже не даст.
- **Дубли `InventoryFailed` не запускают вторую компенсацию** —
  `processed_saga_events` в order-service.

### События (модуль `common`)

| Событие | Кто публикует | Топик | Кто потребляет | Что делает |
|---|---|---|---|---|
| `OrderCreated` | order-service (outbox -> relay) | `orders.events` | payment-service | создать/завершить платёж |
| `OrderCancelled` | order-service (outbox -> relay) | `orders.events` | payment-service | **компенсация**: возврат |
| `OrderFailed` | order-service (outbox -> relay) | `orders.events` | (аудит/уведомления) | заказ не спасён |
| `PaymentCompleted` | payment-service | `payments.events` | order-service, inventory-service | заказ -> PAID; зарезервировать товар |
| `PaymentRefunded` | payment-service | `payments.events` | order-service | заказ -> CANCELLED (конец компенсации) |
| `InventoryReserved` | inventory-service | `inventory.events` | order-service | заказ -> CONFIRMED (конец успеха) |
| `InventoryFailed` | inventory-service | `inventory.events` | order-service | запустить компенсацию / FAILED |

Тип события в «полиглотном» топике (несколько типов в одном) — заголовок
`x-event-type`; key всегда `orderId` -> все события одного заказа в одной
партиции -> порядок шагов saga сохраняется (внутри партиции — FIFO).

### Идемпотентность (этап 6, применённая к saga)

- **order-service**: `processed_saga_events` (PK eventId) — маркер на
  `InventoryReserved` / `InventoryFailed` / `PaymentRefunded` в той же
  транзакции, что и смена статуса. Дубли событий — no-op.
- **payment-service**: `processed_order_events` — маркер и на `OrderCreated`,
  и на `OrderCancelled` (одна таблица, unique event_id).
- **inventory-service**: запись `reservations` (PK orderId) — дубль
  `PaymentCompleted` не создаёт второго резерва и не публикует второе
  событие.

### Как здесь устроена защита от бесконечных retry

Механика та же, что в этапах 5-7, но теперь она защищает **каждый шаг saga**:

1. **Bounded retry в памяти.** Listener пробует обработать событие ещё
   `app.mq.retry.max-retries` раз с exponential backoff
   (`backoff-base * 2^attempt`). Это **конечное** число попыток.
2. **DLT — конечная точка.** После исчерпания retry сообщение уходит в
   dead-letter topic (`*.events.dlt`) с заголовками `x-dl-source-topic` и
   `x-dl-reason`; оригинал ack'ится. Цикла «retry -> сбой -> retry» больше
   нет: либо успех, либо DLT.
3. **Не retry-аемое — сразу DLT.** `NonRetryableException` (бизнес-отказ)
   и poison-записи (нечитаемый JSON) не гоняются по retry — сразу DLT.
4. **DLT не подтверждена — оригинал НЕ ack'ится.** Если саму запись в DLT
   не удалось опубликовать, оригинал возвращается брокеру (redelivery) —
   данные не теряются, но и зацикливания нет: каждая попытка либо доходит
   до DLT, либо откладывается до восстановления брокера.
5. **Сбой БД в шаге saga — тоже transient.** `DataAccessException` (включая
   `OptimisticLockException` от гонки за остаток товара) откатывает
   транзакцию целиком (резерв/статус/маркер — вместе) и идёт в тот же
   bounded retry. После DLT saga-шаг ждёт ручного вмешательства (это
   осознанный компромисс: «бесконечное повторение» — именно то, что мы
   исключаем).

### Что изменилось в коде (по модулям)

**`common`**:
- `OrderCreatedEvent`, `PaymentCompletedEvent`, `InventoryReservedEvent`
  расширены: `productId` + `quantity` (инвентори теперь знает, ЧТО
  резервировать — в Kafka-сценарии оплата предшествует резерву);
- новые события: `PaymentRefundedEvent`, `OrderFailedEvent`;
- новый общий `PaymentStatus` (PENDING/COMPLETED/FAILED/REFUNDED);
- `KafkaConstants`: топик `inventory.events` + `inventory.events.dlt`,
  consumer groups, заголовок `x-event-type`, типы событий, DL-заголовки;
- `RabbitConstants`: routing key'и `order.failed` / `payment.refunded`
  (Rabbit-транспорт тоже знает новые события; saga живёт в Kafka).

**`order-service`**:
- `Order`/`OrderStatus`: поля `productId`, `quantity`; статусы
  `CANCELLING`, `CANCELLED`, `CONFIRMED`, `FAILED`;
  `markConfirmed()`, `markCancelling()`, `markFailed()`;
- `OrderService`: `handleInventoryReserved` (PAID -> CONFIRMED),
  `handleInventoryFailed` (PAID -> CANCELLING + `OrderCancelled`;
  CREATED -> FAILED + `OrderFailed`), `handlePaymentRefunded`
  (CANCELLING -> CANCELLED) — всё через маркер `ProcessedSagaEvent`;
- `ProcessedSagaEvent` + `processed_saga_events` (миграция `V5`) —
  идемпотентность saga-событий;
- Kafka: `KafkaPaymentsEventsListener` (PaymentCompleted + PaymentRefunded
  с `payments.events`) и `KafkaInventoryEventsListener`
  (InventoryReserved + InventoryFailed с `inventory.events`) — dispatch
  по `x-event-type`, bounded retry, DLT;
- outbox: новые типы `ORDER_CANCELLED`/`ORDER_FAILED` (компенсация
  публикуется через outbox, как и всё в order-service — этап 7).

**`payment-service`**:
- `Payment.refund()`: `COMPLETED -> REFUNDED`;
- `handleOrderCancelled` — компенсирующее действие (возврат): маркер
  eventId + refund в одной транзакции; платёж уже REFUNDED/PENDING/FAILED
  или его нет — idempotent skip (null, без повторного возврата);
- `KafkaOrdersEventsListener`: dispatch по `x-event-type`
  (`OrderCreated` + `OrderCancelled`) — один consumer на `orders.events`;
- `KafkaPaymentEventPublisher`: `publishPaymentRefunded` (+ заголовок
  `x-event-type` у всех событий).

**`inventory-service`**:
- `InventoryItem` (`product_id`, `available_quantity`, `reserved_quantity`,
  `@Version`) + `InventoryItemRepository` + миграция `V2` (seed:
  `product-1` / `product-2`);
- `Reservation`: `productId`, `quantity`, `failureReason`; статусы
  `RESERVED` / `RELEASED` / `FAILED`; `release()`;
- `InventoryService.processPaymentCompleted(orderId, productId, quantity,
  correlationId)` — резерв конкретного товара: успех
  (`InventoryReserved`) или провал (`InventoryFailed` + `failureReason`);
  публикация события — в той же транзакции, что и резерв (сбой публикации
  откатывает резерв);
- Kafka: `KafkaConfig`, `KafkaPaymentsEventsListener` (consumes
  `payments.events`, group `inventory-group`, bounded retry + DLT),
  `KafkaInventoryEventPublisher` (публикует в `inventory.events`),
  `KafkaDeadLetterListener` (`payments.events.dlt`);
- `application.yml`: профиль `kafka` (как у order/payment).

### Тесты этапа 8

- **Unit, order-service** (`OrderServiceTest`, +11): `InventoryReserved`
  -> CONFIRMED (и только из PAID); `InventoryFailed` из PAID -> CANCELLING +
  `OrderCancelled`; из CREATED -> FAILED + `OrderFailed`; дубли
  `InventoryFailed`/`PaymentRefunded` — без повторной компенсации;
  `PaymentRefunded` -> CANCELLED (и только из CANCELLING).
- **Unit, payment-service** (`PaymentServiceTest`, +6): возврат
  COMPLETED -> REFUNDED; нет платежа / платёж не COMPLETED — no-op;
  дубликат `OrderCancelled` — без второго возврата; сбой до/после маркера —
  transient (компенсация не теряется, повторная доставка доводит до конца).
- **Unit, inventory-service** (`InventoryServiceTest`, +12;
  `KafkaPaymentsEventsListenerTest`, +6): резерв товара (успех, нет остатка,
  неизвестный товар, симулятор «нет товара», дубль — no-op, release);
  listener: bounded retry -> DLT (ровно max-retries, бесконечного цикла
  нет), poison -> сразу DLT, non-retryable -> сразу DLT, DLT упала ->
  оригинал не ack'ится, `PaymentRefunded` — не для инвентори (ack).
- **E2E, order-service** (`SagaIntegrationTest`, Testcontainers: 3 БД +
  Kafka, три сервиса в одной JVM; пропускается без Docker):
  1. happy path: `POST /api/orders` -> `CONFIRMED`, платёж `COMPLETED`,
     резерв `RESERVED`, товар реально списан из `inventory_items`;
  2. компенсация: симулятор «нет товара» -> `CANCELLED`, платёж
     `REFUNDED`, резерв `FAILED`;
  3. все saga-события одного orderId — в одной партиции (порядок saga).
- **Регрессия**: `KafkaIntegrationTest` (этап 5) и `OutboxIntegrationTest`
  (этап 7) — без изменений, зелёные.

### Проверка руками (Kafka-режим)

```bash
# 1. Инфраструктура: PostgreSQL + Kafka (см. «Запуск», Kafka-версия этапа 5)
#    + теперь и inventory-service (третий терминал):
docker compose up -d db kafka
mvn spring-boot:run -pl payment-service -Dspring-boot.run.profiles=kafka
mvn spring-boot:run -pl inventory-service -Dspring-boot.run.profiles=kafka
mvn spring-boot:run -pl order-service   -Dspring-boot.run.profiles=kafka

# 2. Успешная saga: заказ на 2 шт. product-1
curl -s -X POST http://localhost:8081/api/orders \
  -H 'Content-Type: application/json' \
  -d '{"customerId":"c-1","amount":199.00,"productId":"product-1","quantity":2}'
# через 1-2 с:
curl -s http://localhost:8081/api/orders/<orderId>   # status: CONFIRMED
# платёж COMPLETED (paymentdb), резерв RESERVED (inventorydb):
psql paymentdb  -c "SELECT status FROM payments WHERE order_id='<orderId>';"
psql inventorydb -c "SELECT status, product_id, quantity FROM reservations WHERE order_id='<orderId>';"
psql inventorydb -c "SELECT product_id, available_quantity, reserved_quantity FROM inventory_items;"
#   product-1 | 98 | 2   (было 100 | 0)

# 3. Компенсация: «склад» отказывает
curl -s -X POST http://localhost:8083/internal/simulator/out-of-stock
curl -s -X POST http://localhost:8081/api/orders \
  -H 'Content-Type: application/json' \
  -d '{"customerId":"c-2","amount":50.00,"productId":"product-2","quantity":1}'
# через 1-3 с:
curl -s http://localhost:8081/api/orders/<orderId2>  # status: CANCELLED
#   платёж REFUNDED, резерв FAILED (failure_reason: out of stock)
curl -s -X DELETE http://localhost:8083/internal/simulator/out-of-stock

# 4. События в топиках (kafka-console-consumer):
#   orders.events    : OrderCreated, OrderCancelled / OrderFailed
#   payments.events  : PaymentCompleted, PaymentRefunded
#   inventory.events : InventoryReserved / InventoryFailed
#   все события одного orderId — с одним key (порядок внутри партиции)
```

### Ограничения этапа 8 (осознанно НЕ сделано — будет позже)

- **Нет retry из DLT.** Попадание в DLT — конец автоматизации; «оживить»
  сообщение нужно вручную (переслав в исходный топик). Автовозврат из DLT —
  следующая ступень надёжности (и источник зацикливаний, если не
  ограничить).
- **Компенсация inventory не нужна в этом сценарии.** Товар резервируется
  ПОСЛЕ оплаты, поэтому при `InventoryFailed` откатывать в инвентори
  нечего (не зарезервировали — не освобождаем). Состояние `RELEASED` и
  `release()` есть в модели (и в тестах) для полноты жизненного цикла
  резерва.
- **Saga-состояние в order-service — только статус заказа.** Отдельная
  saga-таблица (шаги, таймауты, «saga-менеджер») не введена: для этого
  сценария статус + маркеры eventId достаточны, а «менеджерами» служат
  сами события. Для длинных/многошаговых sag это был бы следующий шаг.
- **Таймаута «застрявшей» saga нет.** Если PaymentCompleted потерялся
  (DLT), заказ висит в CREATED без автотаймаута на FAILED. Детектор
  застревших заказов (скан по возрасту) — вместе с наблюдаемостью (этап 9).
- **Rabbit-транспорт не прогоняет полную saga.** Новые события
  (`PaymentRefunded`, `OrderFailed`) добавлены в routing Rabbit-транспорт
  (routing key'и), но сценарий saga спроектирован и проверен на Kafka —
  основном транспорте проекта с этапа 5.
- **notification/audit не знают о CONFIRMED/CANCELLED** — они слушают
  события этапа 4; подписка на новые saga-состояния — вместе с
  наблюдаемостью.

### Критерии завершения этапа 8

- [x] `InventoryItem` (productId, availableQuantity, reservedQuantity) +
      миграция `V2` (seed: product-1/product-2); расширенная
      `Reservation` (productId, quantity, FAILED + failureReason).
- [x] Успешный сценарий: `OrderCreated` -> платёж `PaymentCompleted` ->
      резерв `InventoryReserved` -> заказ `CONFIRMED` (E2E + unit).
- [x] Сбой сценария: `InventoryFailed` -> компенсация -> `PaymentRefunded`
      -> заказ `CANCELLED` (E2E + unit); сбой до оплаты -> `FAILED`.
- [x] Все 7 событий (`OrderCreated`, `PaymentCompleted`,
      `InventoryReserved`, `InventoryFailed`, `PaymentRefunded`,
      `OrderCancelled`, `OrderFailed`) в `common` с JSON-контрактом.
- [x] key=orderId: все события одного заказа в одной партиции (E2E).
- [x] Идемпотентность: дубли `InventoryFailed` не запускают вторую
      компенсацию; дубли `PaymentRefunded` — без побочных эффектов;
      дубли `OrderCancelled` — без второго возврата; дубли резерва — no-op.
- [x] Сбой компенсации не теряет её (маркер + refund в одной транзакции;
      fault points REFUND_BEFORE/AFTER_MARKER покрыты тестами).
- [x] Нет бесконечных retry: bounded retry в памяти (max-retries +
      backoff) -> DLT; non-retryable/poison — сразу DLT; DLT не
      подтверждена -> оригинал не ack'ится (unit: ровно 3 попытки, DLT, ack).
- [x] Регрессия этапов 5-7 зелёная; Docker-тесты корректно пропускаются
      без Docker-демона.
- [x] README: что такое saga, orchestration vs choreography (и почему
      choreography), компенсация, saga != распределённая транзакция,
      состояния, защита от бесконечных retry, проверка руками.

---

## Этап 8B: конкурентная обработка и идемпотентность saga

Этап 8 (saga) показал, что **логика** saga верна. Этап 8B отвечает на
вопрос: что происходит, когда одни и те же события приходят **не по
одному, а параллельно** (Kafka at-least-once + рестарт consumer'а + два
инстанса + redelivery после временных сбоев). Цель: любое совпадение —
дубликаты, гонки, параллельная обработка — **не создаёт второго платежа,
второго резерва, второй компенсации и не ломает состояние**.

### Четыре разных явления (не путать)

В «дублях» событий обычно смешивают четыре разных вещи. Для каждого —
своя защита:

| Явление | Что это | Пример из проекта | Защита |
|---|---|---|---|
| **Duplicate event** | Одна и та же Kafka-запись (один `eventId`) доставляется **больше одного раза** — redelivery после падения consumer'а до ack, повтор после временного сбоя | Consumer упал между обработкой и commit offset — брокер доставит ту же запись снова | **Маркер `eventId`** (PK/unique) в той же транзакции, что и бизнес-операция: вторая доставка — no-op |
| **Duplicate business operation** | **Разные** `eventId`, но одна и та же бизнес-операция: «оплатить заказ X», «зарезервировать товар Y для заказа X» | Заказ X повторно отправил `OrderCreated` с новым eventId (например, оператор повторил действие); два разных события просят резерв на один `orderId+productId` | **Бизнес-ключ + unique-ограничение**: `payments.order_id` UNIQUE, unique(order_id, product_id) на reservations + guard по статусу (платёж уже COMPLETED / резерв уже есть) |
| **Race condition** | Две (или более) транзакции **одновременно** читают состояние, оба читают «старое» значение, и оба принимают решение на его основе | Два consumer'а одновременно увидели «заказа/платежа/резерва ещё нет» и оба пытаются создать запись | **Unique-ограничение разрешает гонку**: записи сериализуются на уровне БД, ровно один победитель, проигравший получает unique_violation -> откат -> no-op (redelivery станет no-op по маркеру/бизнес-ключу) |
| **Concurrent duplicate processing** | Комбинация: дубликаты **и** параллельно — одна и та же eventId обрабатывается несколькими потоками/инстансами **одновременно** | Инстансы A и B читают один и тот же topic (разные consumer group) и одновременно получают одну и ту же запись `PaymentCompleted` | Маркер eventId + unique(event_id): гонка разрешается **до** бизнес-операции (шлюз вызывается один раз, резерв один, событие одно); плюс unique по бизнес-ключу как второй рубеж |

Ключевое: **проверка в коде («нет записи — значит, можно создать») — это
оптимизация/быстрый путь, а не гарантия.** Гарантию даёт
unique-ограничение (см. ниже, «Почему проверки без транзакции не
работают»).

### Три уровня идемпотентности (как в этапе 6, применённые ко всем consumer'ам)

Каждый consumer saga-событий защищён в три уровня:

1. **Consumer-маркер (технический)** — таблица маркеров eventId,
   вставка в **той же транзакции**, что и бизнес-операция:
   - order-service: `processed_payment_events` (PaymentCompleted, этап 6),
     `processed_saga_events` (InventoryReserved / InventoryFailed /
     PaymentRefunded, этап 8);
   - payment-service: `processed_order_events` (OrderCreated /
     OrderCancelled, этап 6);
   - inventory-service: `processed_events` (PaymentCompleted /
     OrderCreated, **добавлено в 8B**).
   `eventId` — PRIMARY KEY: redelivery одной и той же eventId не
   перерабатывается; конкурентная гонка двух доставок разрешается
   unique-ограничением (проигравший — no-op, без второго платежа/резерва/события).
2. **Бизнес-ключ (бизнес-уровень)** — «одна бизнес-операция на сущность»:

   | Сущность | Бизнес-ключ | Ограничение в БД |
   |---|---|---|
   | Платёж (Payment) | `orderId` | `payments.order_id` UNIQUE |
   | Резерв (Reservation) | `orderId + productId` | unique-индекс `ux_reservations_order_product` (migration V3 inventory) |
   | Компенсация (возврат) | `orderId` | маркер eventId OrderCancelled + guard по статусу (COMPLETED -> REFUNDED один раз) + `payments.order_id` UNIQUE |

   Событие с **новым** eventId на тот же бизнес-ключ не создаёт второй
   записи: либо уже есть запись (no-op), либо concurrent-победитель
   (unique_violation -> откат).
3. **Unique-ограничения в PostgreSQL** — сами PK/UNIQUE-индексы:
   последний рубеж, который **физически не позволяет** двум записям
   «пересечься». Проверки в коде могут устареть (баг, рефакторинг,
   конкурентное чтение) — ограничение нет.

Порядок важности: сначала маркер eventId (дёшево и до вызова
платёжного шлюза), затем бизнес-проверка, затем — сама запись, которую
«страхует» unique-ограничение. `flush()` после вставки маркера/платежа
обязателен: eventId — назначаемый `@Id`, без явного flush Hibernate
выполнил бы INSERT только на commit, и unique-конфликт всплыл бы уже
после метода, а не внутри (см. Javadoc `PaymentService.processOrderCreated`).

### Почему «проверка в коде» без unique-ограничения не работает

Классическая ошибка: «я же проверяю `existsBy...` перед `save`». Это
**TOCTOU** (time-of-check to time-of-use) — между проверкой и записью
состояние может измениться. Два consumer'а, один и тот же заказ:

```
Время  ->

consumer A:  Чтение: «платежа нет»        | Проверка ОК |
consumer B:         Чтение: «платежа нет» | Проверка ОК |
consumer A:                                        | save(payment)  -> УСПЕХ
consumer B:                                        | save(payment)  -> УСПЕХ (!!!)

Итог: ДВА платежа на один заказ. Проверки оба прошли честно —
они прочитали состояние ДО записи конкурента.
```

Почему «просто» unique-ограничение это чинит, а «просто» проверка — нет:

- **Проверка в коде читает закоммиченное состояние.** Пока consumer B
  читает, запись A ещё не закоммичена (она внутри транзакции A) — B её
  не видит. Проверка B проходит. Оба пишут. Без ограничения БД не
  может ничего сделать.
- **Unique-ограничение проверяет на момент ЗАПИСИ и сериализует
  конфликтующие INSERT/UPDATE на уровне БД.** INSERT B блокируется,
  ждёт commit A, видит дубль и падает unique_violation. Rовно один
  победитель — независимо от того, что «думали» проверки в коде.

А «проверка в той же транзакции, что и запись» **тоже недостаточна**
без ограничения: каждая транзакция проверяет состояние только на момент
своего чтения, а незакоммиченную запись другой не видит — и обе пишут —
транзакционность гарантирует атомарность ОДНОЙ транзакции, но не
«атомарность» двух независимых.

Вывод (механика этапов 6/8B, в одном предложении): **проверка в коде —
быстрый путь и читаемый лог; unique-ограничение — гарантия; маркер
eventId в той же транзакции — связывает их вместе и делает повторную
доставку idempotent no-op.**

### Optimistic locking (`@Version`) — где и зачем

Гонки бывают не только «создать запись дважды», но и «прочитать строку,
изменить, записать» (read-modify-write). Здесь unique-ограничение не
поможет (строка одна, запись легитимная) — помогает **оптимистичный
лок** (`@Version`):

- `orders.version` (миграция V6) — смена статуса заказа (PAID /
  CONFIRMED / CANCELLING / CANCELLED); `payments.version` (V3) —
  смена статуса платежа; `inventory_items.version` — движение остатка
  (`available -= q, reserved += q`).
- Механика: Hibernate делает `UPDATE ... WHERE id=? AND version=N`.
  Если конкурентная транзакция успела закоммитить своё изменение
  (version стал N+1) — UPDATE затронул **0 строк** ->
  `OptimisticLockException` -> откат -> listener повторит доставку ->
  повтор станет no-op по маркеру/бизнес-ключу/статусу.
- Цена: редкий «проигрыш гонки» (extra redelivery) вместо блокировок;
  для нагрузки учебной saga это правильный выбор.
- **Почему `@Version` НЕ нужен на `reservations`**: строка резерва
  создаётся один раз (RESERVED/FAILED) и не переписывается —
  read-modify-write гонки на ней нет; защита — unique(order_id,
  product_id) + маркер eventId. (Перевод в RELEASED — ручной,
  не событийный.)

### Что изменилось в коде (8B)

- **common** — без изменений (события уже несут `eventId`).
- **order-service**
  - миграция `V6__stage8b_concurrency.sql`: `orders.version` + CHECK
    по статусам;
  - `@Version` на `Order`; `Order.readCopy(...)` для конкурентных
    unit-тестов (каждый «consumer» читает свою копию строки);
  - конкурентные unit-тесты в `OrderServiceTest` (ниже).
- **payment-service**
  - миграция `V3__stage8b_concurrency.sql`: `payments.version` + CHECK
    по статусам (бизнес-ключ `payments.order_id` UNIQUE — с этапа 5);
  - `@Version` на `Payment`;
  - `KafkaOrdersEventsListener`: consumer group теперь настраивается
    свойством `app.kafka.payments-consumer-group` (по умолчанию
    `payments-group`) — E2E-тест конкурентности запускает второй
    инстанс с другой группой (параллельные поставки одной записи);
  - конкурентные unit-тесты в `PaymentServiceTest` + новый E2E
    `PaymentConcurrencyIntegrationTest` (два инстанса, реальный Kafka).
- **inventory-service** (8B дораскрыл защиту до полного паритета с
  этапами 6/8):
  - миграция `V3__reservation_business_key.sql`: частичный
    unique-индекс `ux_reservations_order_product` на
    (order_id, product_id);
  - миграция `V4__processed_events.sql` + `ProcessedEvent` +
    `ProcessedEventRepository`: **маркер eventId** (ранее у inventory
    была только бизнес-защита по записи reservations);
  - `InventoryService.processAndPublish`: маркер eventId -> бизнес-
    проверка -> резерв/остаток + публикация — всё в одной транзакции;
  - `ConsumerFaultSimulator` (BEFORE_MARKER / AFTER_MARKER) + хуки
    `/internal/simulator/fault/{point}` — сбой между проверкой и
    записью детерминированно;
  - `@Version` на `InventoryItem` (гонка за остаток);
  - конкурентные unit-тесты в `InventoryServiceTest` (маркер-гонка,
    бизнес-ключ-гонка, fault points).
- **E2E** (Testcontainers, без Docker пропускаются): `SagaIntegrationTest`
  (тесты 4–5: replay PaymentCompleted + бизнес-дубликат; replay
  PaymentRefunded) и `PaymentConcurrencyIntegrationTest` (два
  инстанса payment-service: два одинаковых OrderCreated -> ровно один
  платёж; два одинаковых OrderCancelled -> ровно один возврат).

### Тесты этапа 8B (требование -> тесты)

| Требование | Unit-тесты | E2E-тесты (Docker) |
|---|---|---|
| Два одинаковых события **параллельно** (concurrent duplicate) | `OrderServiceTest.handlePaymentCompleted/handleInventoryReserved/handleInventoryFailed/handlePaymentRefunded_twoConcurrentDuplicates_*`; `PaymentServiceTest.processOrderCreated/handleOrderCancelled_twoConcurrentDuplicates_*`; `InventoryServiceTest.paymentCompleted_twoConcurrentDuplicates_sameEventId_*` | `PaymentConcurrencyIntegrationTest.twoIdenticalOrderCreatedEvents_*` (4 параллельные попытки: 2 записи x 2 инстанса) |
| Ровно **один** платёж | `PaymentServiceTest.processOrderCreated_twoConcurrentDuplicates_exactlyOnePayment` (1 платёж, 1 PaymentCompleted, 1 маркер) | `PaymentConcurrencyIntegrationTest` (count payments = 1, COMPLETED; count PaymentCompleted = 1; DLT = 0) |
| Ровно **один** резерв | `InventoryServiceTest.paymentCompleted_twoConcurrentDuplicates_sameEventId_exactlyOneReservation` и `..._sameBusinessKey_exactlyOneReservation` (1 резерв, 1 InventoryReserved) | `SagaIntegrationTest` (сaga happy path: RESERVED, остаток списан один раз) |
| Ровно **одна** компенсация | `OrderServiceTest.handleInventoryFailed_twoConcurrentDuplicates_exactlyOneCompensation`; `PaymentServiceTest.handleOrderCancelled_twoConcurrentDuplicates_exactlyOneRefund` | `PaymentConcurrencyIntegrationTest.twoIdenticalOrderCancelledEvents_*` (REFUNDED, count PaymentRefunded = 1, DLT = 0); `SagaIntegrationTest.sagaCompensation_*` |
| Повторный **PaymentRefunded** не дублирует возврат | `OrderServiceTest.handlePaymentRefunded_duplicateEventId_shouldHaveNoSideEffects`, `handlePaymentRefunded_twoConcurrentDuplicates_orderCancelledOnce`; `PaymentServiceTest.handleOrderCancelled_duplicateEventId_shouldNotRefundTwice` | `SagaIntegrationTest.sagaCompensation_replayedPaymentRefunded_noSecondCompensation` (та же запись повторно: CANCELLED, ровно один OrderCancelled) |
| Concurrent duplicate **не ломает состояние** | Все `*_twoConcurrentDuplicates_*` + `handleInventoryFailed_crashBetweenCheckAndMarkerWrite_redeliveryProcessedOnce` (состояние после гонки + redelivery — то же, что и после одной обработки) | `SagaIntegrationTest.sagaHappyPath_replayedAndBusinessDuplicatePaymentCompleted_noSideEffects` (CONFIRMED, ровно один OrderPaid, платёж COMPLETED) |
| Сбой **между проверкой и записью** не ломает идемпотентность | Fault points в трёх сервисах: `..._faultBeforeMarker_...` / `..._faultAfterMarker_...` (order: PaymentCompleted; payment: OrderCreated/OrderCancelled; inventory: PaymentCompleted) — transient -> откат всей транзакции (ни маркера, ни операции) -> one-shot redelivery проходит; плюс `paymentCompleted_uniqueViolationBetweenCheckAndWrite_redeliveryIsNoOp` (TOCTOU: чтение до коммита конкурента, unique ловит, redelivery — no-op) | — (E2E-сбой потребует оркестрации контейнеров; покрывается unit детерминированно) |

Запуск (общий раздел — «Тесты»;
8B-набор):

```bash
mvn test                                # все модули (unit всегда, E2E — при Docker)
mvn -pl inventory-service test          # 24 unit (конкурентность 8B: маркер/бизнес-ключ/fault)
mvn -pl payment-service test            # unit + PaymentConcurrencyIntegrationTest (Docker)
mvn -pl order-service test              # unit + SagaIntegrationTest, тесты 4–5 (Docker)
# без Docker-демона E2E-тесты пропускаются, unit исполняются — сборка зелёная
```

### Проверка руками (как создать дубликаты)

```bash
# 1. Инфраструктура + 4 сервиса (Kafka-режим), как в «Этап 8», «Проверка руками».
#
# 2. Дубликат события (та же eventId): отправить ту же запись ДВАЖДЫ.
#    Возьмите JSON PaymentCompleted из лога order-service или из топика:
#    ./infra/kafka/kafka-view.sh list payments.events
#    и отправьте его второй раз (та же key, те же заголовки):
#    ./infra/kafka/kafka-view.sh send payments.events <orderId> '<JSON PaymentCompleted>'
#    -> лог order-service: DUPLICATE PaymentCompleted ... already processed — skipping
#    -> OrderPaid в orders.events — всё ещё ровно ОДИН, статус заказа не изменился.
#
# 3. Duplicate business operation: то же самое, но с НОВЫМ eventId в JSON
#    (замените поле eventId на случайный UUID).
#    -> business-защита: статус уже CONFIRMED, не CREATED — ignoring, OrderPaid не публикуется.
#
# 4. Sбой между проверкой и записью (one-shot):
#    curl -X POST http://localhost:8082/internal/simulator/fault/before-marker
#    curl -X POST http://localhost:8082/internal/simulator/fault/after-marker  # либо это
#    и затем событие (п. 2): первая попытка упадёт (transient -> retry в памяти),
#    вторая — пройдёт. Состояние — как будто сбоя не было.
```

### Ограничения этапа 8B (осознанно НЕ сделано)

- **Kafka idempotent producer / transactional producer** не включены:
  дедупликация — на уровне consumer'ов (маркер eventId), producer'ы
  просто публикуют (at-least-once по цепочке — осознанный выбор этапа 5).
- **Нет распределённых блокировок** (Redis/Zookeeper): все гонки
  разрешаются на уровне одной PostgreSQL (unique-ограничения + @Version) —
  этого достаточно, пока у каждого сервиса одна БД и saga-состояния
  живут в ней.
- `reservations` без `@Version` (write-once строка; см. выше).
- notification/audit — fire-and-forget слушатели (этап 4), их идемпотентность
  не требуется по ТЗ (уведомление/аудит-запись не меняют saga-состояния).
- E2E «сбой между проверкой и записью» покрывается unit-тестами с fault
  points (детерминированно); оркестрация «убить контейнер в момент X» —
  за рамками учебного проекта.

### Критерии завершения этапа 8B

- [x] Все consumer saga-событий идемпотентны в три уровня: маркер
      eventId (processed_* в одной транзакции с операцией) + бизнес-ключ
      + unique-ограничение в PostgreSQL (inventory получил маркер —
      паритет с order/payment).
- [x] Бизнес-ключи: Payment — `orderId` (UNIQUE); Reservation —
      `orderId + productId` (unique-индекс V3); компенсация — eventId
      OrderCancelled + guard по статусу + `payments.order_id` UNIQUE.
- [x] Optimistic locking: `@Version` + `version`-колонки на orders /
      payments / inventory_items; объяснено, почему не на reservations.
- [x] Unit-тесты: два одинаковых события параллельно (concurrent
      duplicate) во всех трёх сервисах; ровно один платёж / резерв /
      компенсация; повторный PaymentRefunded — без второго возврата;
      concurrent duplicate не ломает состояние; сбой между проверкой и
      записью (fault points) не ломает идемпотентность.
- [x] E2E (Testcontainers): два инстанса payment-service с разными
      consumer group'ами — два одинаковых OrderCreated -> ровно один
      платёж и один PaymentCompleted; два одинаковых OrderCancelled ->
      ровно один возврат и один PaymentRefunded; DLT пуста. Replay
      PaymentCompleted/PaymentRefunded в SagaIntegrationTest — без
      побочных эффектов.
- [x] README: четыре явления (duplicate event / duplicate business
      operation / race condition / concurrent duplicate processing),
      почему «проверка в коде» без unique-ограничения недостаточна
      (TOCTOU), три уровня защиты, optimistic locking.
- [x] Регрессия этапов 5-8 зелёная; без Docker-демона E2E-тесты
      корректно пропускаются.

---

## Этап 8C: poison messages, DLQ и безопасный replay

Этап 8B показал, что **дубли** опасны. Этап 8C отвечает на другой вопрос:
что делать, если сообщение **некорректно** — его нельзя ни обработать, ни
повторять бесконечно. Одиночный poison message не должен блокировать
остальные события, а после устранения причины сообщение должно можно
**безопасно повторить (replay)** без дублей и повторных компенсаций.

### Что такое poison message

Poison message — сообщение, которое consumer **не может обработать ни при
каких условиях**: битое тело (не JSON), неизвестный тип события, нарушенная
схема, нарушение бизнес-правил. Повторная доставка такого сообщения не
помогает — результат будет тем же. Поэтому:

- **нельзя бесконечно requeue/retry**: каждая неудачная попытка занимает
  consumer и (при manual ack + synchronous listener) **блокирует
  партицию** — все следующие сообщения этой партиции (а это все события
  конкретного заказа!) ждут за poison'ом. Это head-of-line blocking;
- **нельзя молча выбрасывать** (silently drop): событие исчезнет без
  следа, saga зависнет в промежуточном состоянии, и никто не поймёт
  почему;
- **нельзя падать с исключением в listener'е** без контроля: Spring
  Kafka-контейнер по умолчанию redeliver'ит сообщение (или, при
  `AckMode.RECORD` и ошибке, откатит offset) — и получим тот же зацикл
  или, хуже, сбитые offset'ы группы.

Правильный выход — **DLT (Dead Letter Topic)**: после ограниченного числа
попыток (или сразу, если retry бессмысленен) сообщение перепубликуется в
отдельный топик-«кладбище» и **ack'ится только после подтверждения
записи в DLT**. Основная партиция продолжает двигаться; запись остаётся
в DLT как артефакт для диагностики и replay.

### Когда сообщение попадает в DLQ (и с какой причиной)

Единый конвейер `KafkaConsumerPipeline` (в `common`) — одна линия
обработки для ВСЕХ Kafka-listener'ов order/payment/inventory. Listener
отвечает только за dispatch по `x-event-type` и бизнес-хэндлер.

| Что обнаружено | Поведение | Причина в DLQ |
|---|---|---|
| тело не JSON | сразу DLQ (повторять parse бессмысленно) | `INVALID_JSON` |
| `x-event-type` не из известного словаря (`KNOWN_EVENT_TYPES`) | сразу DLQ (consumer не должен гадать) | `UNKNOWN_EVENT_TYPE` |
| тип известен, но не для этого сервиса | skip + ack, без DLQ (это не ошибка) | — |
| нарушена схема (нет `orderId`, `amount <= 0`, нет `quantity` и т.п.) | сразу DLQ | `SCHEMA_VIOLATION` |
| нарушено бизнес-правило (напр. `PaymentCompleted` без `paymentId`) | сразу DLQ | `BUSINESS_RULE_VIOLATION` |
| transient-сбой (БД недоступна, платёжный шлюз down, сбой publish) | **bounded retry в памяти** (`app.mq.retry.max-retries` + backoff `app.mq.retry.backoff-base`) -> после исчерпания | `RETRY_EXHAUSTED` |
| `NonRetryableException` (шлюз отклоняет, бизнес-ошибка) | сразу DLQ | `NON_RETRYABLE` |
| непредвиденное исключение (NPE и т.п.) | сразу DLQ (с сохранением типа) | `UNEXPECTED` |

Причина пишется в заголовок `x-dl-reason` в формате `КОД: детали` — код
машиночитаем (метрики, фильтр), детали — для человека.

### Как устроена запись в DLT (почему «не блокирует»)

1. Pipeline **никогда не выбрасывает** исключение наружу из listener'а —
   все ветки завершаются либо `ack`, либо попыткой записи в DLT.
2. Публикация в DLT — **синхронная и подтверждённая**:
   `KafkaTemplate.send(dlTopic, ...).get(confirmTimeout)`.
3. `ack` оригинала — **только после** подтверждения записи в DLT. Если DLT
   недоступна в этот момент — оригинал НЕ ack'ится, и Kafka честно
   redeliver'ит сообщение позже (ничего не теряется).
4. Защита от «DLT упала и лежит»: если **одна и та же запись**
   (`topic-partition-offset`) не может попасть в DLT
   `app.mq.dlt.max-publish-failures` (по умолчанию 3) раз подряд —
   pipeline делает **осознанный drop**: ack'ит оригинал и считает
   метрику `mq.dlq.dropped`. Это trade-off «одно потерянное сообщение vs
   вечный стоп всей партиции»: потерю видно по метрике, а стоп потока —
   нет (он проявляется как «saga зависла» у всех заказов этой партиции).

Запись в DLT несёт всё, что нужно для replay:

- исходный `value` (тело события) и `key` (= `orderId` — replay вернётся
  в ту же партицию, порядок по заказу сохранён);
- исходные заголовки события (`x-event-type`, `x-correlation-id` ...);
- добавленные `x-dl-source-topic` (в какой топик replay) и
  `x-dl-reason` (почему упало);
- `eventId`: если тело — JSON с `eventId`, берётся из тела; если нет
  (poison non-JSON) — fallback `topic:offset` (уникален в пределах DLT).

### Безопасный replay

Replay — это **перепубликация** записи из DLQ обратно в исходный топик
(с исходным key/value/headers). Безопасность replay НЕ обеспечивается
механизмом replay, а **идемпотентностью consumer'ов** (этапы 6/8B):

- технический уровень: маркер `processed_*.event_id` в одной транзакции с
  бизнес-операцией — повторный eventId = no-op;
- бизнес-уровень: `payments.order_id` UNIQUE, `reservations(order_id,
  product_id)` UNIQUE, статусные guards (`PAID → CONFIRMED` только из
  `CREATED`);
- уровень компенсации: повторный `PaymentRefunded` не возвращает деньги
  второй раз (статус `REFUNDED` уже установлен).

Поэтому:

- **replay не удаляет запись из DLQ** — Kafka append-only, DLQ остаётся
  аудиторским следом («здесь было то-то, причина такая-то, в такой-то
  момент»);
- **повторный (двойной) replay** той же записи безопасен: consumer
  признает eventId/бизнес-ключ уже обработанным и делает no-op;
- replay не создаёт **повторных компенсаций**: повторный
  `PaymentRefunded`/`OrderCancelled` проходит те же статусные guards.

### Как replay на практике (REST)

Каждый сервис знает свои DLQ-топики и поднимает REST-контроллер
(`DlqReplayController` из `common`):

```bash
# список записей DLQ (eventId, тип, key, причина, preview тела)
curl http://localhost:8081/internal/dlq/orders.events.dlt

# точечный replay только выбранных eventId (безопасный сценарий:
# сначала фиксим причину, потом replay'им конкретное сообщение)
curl -X POST http://localhost:8081/internal/dlq/orders.events.dlt/replay \
     -H 'Content-Type: application/json' \
     -d '{"eventIds": ["<eventId>"]}'

# replay ВСЕХ текущих записей (до 200) — осторожно, см. «риски»
curl -X POST http://localhost:8081/internal/dlq/orders.events.dlt/replay \
     -H 'Content-Type: application/json' -d '{}'

# метрики DLQ
curl http://localhost:8081/internal/dlq/metrics
```

Типичный сценарий оператора:

1. алерт: `mq.dlq.size` вырос / `mq.dlq.events` растёт;
2. `GET /internal/dlq/{topic}` — смотрим причину: `RETRY_EXHAUSTED`
   (шлюз был down) vs `INVALID_JSON` (producer сломан);
3. если `RETRY_EXHAUSTED`/`NON_RETRYABLE` и причина устранена — точечный
   replay по eventId;
4. если `INVALID_JSON` — replay не поможет (тело всё равно битое): чиним
   producer, запись в DLQ остаётся как свидетельство инцидента;
5. после replay проверяем результат по БД сервиса и метрикам
   (`mq.replay.messages`, `mq.processed.messages`).

### Риски replay (почему он «безопасен» только при условиях)

- **Причина не устранена** — replay просто вернёт сообщение в DLQ второй
  раз (новая запись, `RETRY_EXHAUSTED` снова). Это видно в DLQ, но
  «автоматический replay в цикле» делать нельзя.
- **Порядок**: replay'нутая запись добавляется в КОНЕЦ топика — после
  более новых событий. Consumer'ы защищены идемпотентностью, но
  «старое» событие может увидеть уже изменившееся состояние (напр. заказ
  уже CONFIRMED) — это обрабатывается статусными guards (ignoring), а не
  ошибкой.
- **Consumer без идемпотентности**: если consumer не имеет маркера
  eventId, replay создаст дубли (второй платёж!). Replay безопасен только
  для идемпотентных consumer'ов — это условие этапов 6/8B, и оно
  прописано в критериях.
- **Масштаб**: replay «всех записей» при большом скоплении в DLQ —
  ударный поток в основную тему; точечный replay по eventId — предпочтителен.
- **DLQ не является накопителем на века**: размер (`mq.dlq.size`)
  мониторится; старые записи в учебном проекте не удаляются
  (append-only — осознанно), в проде нужна политика TTL/архивации.

### Метрики (Micrometer)

| Метрика | Тип | Что значит |
|---|---|---|
| `mq.dlq.events` (тег `topic`) | counter | сколько сообщений упало в DLQ (по кодам причин) |
| `mq.dlq.size` (тег `topic`) | gauge | текущий размер DLQ (latest−earliest по партициям) |
| `mq.dlq.error.rate` (тег `topic`) | gauge | доля некорректных/упавших событий от всех обработанных |
| `mq.dlq.dropped` (тег `topic`) | counter | осознанные drop'ы при недоступной DLQ (критично!) |
| `mq.replay.operations` | counter | сколько раз вызывали replay |
| `mq.replay.messages` | counter | сколько сообщений перепубликовано из DLQ |
| `mq.processed.messages` (тег `topic`, `outcome`) | counter | SUCCESS / DUPLICATE / SKIPPED — повторно обработанные = DUPLICATE |

### Изменения в коде (этап 8C)

`common` (новый пакет `com.example.mq.common.dlq`):

- `KafkaConsumerPipeline` — единый конвейер: parse → validation →
  business → handler, bounded retry, DLT-ветка с подтверждением, drop-защита;
- `DlqReasons` — коды причин и формат `КОД: детали`;
- `EventValidation` — проверки схемы/бизнеса (required, amount > 0 ...);
- `DlqMetrics` — все метрики этапа;
- `DlqRecord` — представление записи DLQ (eventId из JSON или
  `topic:offset`), `DlqReplayer` — list/size/replay (AdminClient +
  одноразовый consumer для инспекции), `ReplayResult`;
- `DlqReplayController` — REST `GET/POST /internal/dlq/{dltTopic}`,
  `GET /internal/dlq/metrics`;
- `KafkaDlqConfig` — общие бины (`DlqMetrics`, контроллер); импортируется
  сервисами через `@Import`;
- `KafkaConstants.KNOWN_EVENT_TYPES` + `isKnownEventType`;
- `MqProperties`: `app.mq.dlt.max-publish-failures` (default 3).

Сервисы (order/payment/inventory):

- `KafkaConfig` — бины `KafkaConsumerPipeline` (по одному на DLT-топик)
  и `DlqReplayer` (destroyMethod `close`);
- listener'ы переписаны на конвейер: dispatch по `x-event-type`, unknown
  → DLQ, чужой известный тип → skip, бизнес-валидация событий
  (`PaymentCompleted` должен нести `paymentId` и т.п.);
- unit-тесты listener'ов переписаны под конвейер (причины `INVALID_JSON:`,
  `UNKNOWN_EVENT_TYPE:`, `RETRY_EXHAUSTED:`, `NON_RETRYABLE:`), добавлены
  тесты drop-защиты и unknown-type.

### Тесты этапа 8C (требование → тест)

| Требование | Тест |
|---|---|
| invalid JSON → DLQ, без обработки | `KafkaConsumerPipelineTest.invalidJson_goesToDlt_handlerNotInvoked`; `KafkaPaymentsEventsListenerTest.poisonRecord_shouldGoToDltImmediatelyWithoutProcessing`; E2E `DlqReplayIntegrationTest.invalidJsonPoison_goesToDlt_andDoesNotBlockSamePartition` |
| unknown eventType → DLQ | `KafkaConsumerPipelineTest.unknownEventType_goesToDltAndAck`; `KafkaPaymentsEventsListenerTest.unknownEventType_goesToDlt`; E2E `unknownEventType_goesToDlt_andFlowContinues` |
| schema/business violation → DLQ | `KafkaConsumerPipelineTest.schemaViolation_missingRequiredField_goesToDlt`, `businessRuleViolation_goesToDlt` |
| poison не блокирует остальные события (та же партиция!) | E2E `invalidJsonPoison_goesToDlt_andDoesNotBlockSamePartition` (valid-событие за poison'ом с той же key обработано) |
| bounded retry → DLQ (RETRY_EXHAUSTED) | `KafkaConsumerPipelineTest.transient_retriesExhausted_goesToDltAfterMaxAttempts`; E2E `replayFromDlt...` (шлюз down) |
| non-retryable → сразу DLQ | `KafkaConsumerPipelineTest.nonRetryable_goesToDltImmediately` |
| после DLQ replay событие обработалось один раз | E2E `replayFromDlt_processedOnce_secondReplayCreatesNoDuplicates` (шаг 2) |
| повторный replay — без дублей | E2E там же (шаг 3): один платёж, один маркер, один PaymentCompleted |
| запись остаётся в DLQ (append-only) | E2E там же (шаг 4): size не уменьшился |
| DLT недоступна → no ack, затем drop + ack (партиция живёт) | `KafkaConsumerPipelineTest.dltPublishFails_...`; `KafkaPaymentsEventsListenerTest.dltPublishFailsBeyondLimit_recordDroppedAndAcked_partitionKeepsMoving` |
| метрики отражают DLQ и replay | `KafkaConsumerPipelineTest.dlqMetrics_errorRate_andDuplicates`; E2E (GET `/internal/dlq/metrics` в каждом сценарии) |

### Команды проверки

```bash
cd /d/study/MQ

# весь проект (unit; E2E Testcontainers пропускаются без Docker)
mvn clean test

# только новые unit-тесты конвейера
mvn -pl common test -Dtest='KafkaConsumerPipelineTest,EventValidationTest'

# E2E DLQ/replay (нужен Docker)
mvn -pl payment-service test -Dtest=DlqReplayIntegrationTest
```

### Проверка руками (Docker Compose)

```bash
# 1) Поднимаем стек и создаём заказ (happy path — как в этапе 8).
#
# 2) Poison в orders.events (не JSON, тип OrderCreated):
#    key: <orderId-UUID>, header x-event-type: OrderCreated, value: {broken
#    -> orders.events.dlt получает запись (x-dl-reason: INVALID_JSON: ...),
#       другие заказы в это время обрабатываются.
#
# 3) Unknown type:
#      header x-event-type: MysteryEvent, value: {}
#    -> UNKNOWN_EVENT_TYPE в DLT.
#
# 4) Transient + replay:
#    curl -X POST http://localhost:8081/internal/simulator/fail-all
#    создаём заказ -> событие уходит в DLT (RETRY_EXHAUSTED), платежа нет.
#    curl -X DELETE http://localhost:8081/internal/simulator/fail-all
#    curl http://localhost:8081/internal/dlq/orders.events.dlt            # найти eventId
#    curl -X POST http://localhost:8081/internal/dlq/orders.events.dlt/replay \
#         -d '{"eventIds":["<eventId>"]}' -H 'Content-Type: application/json'
#    -> платёж создан, заказ пошёл дальше. Повторить тот же replay:
#    изменений нет (один платёж, один маркер, один PaymentCompleted).
#
# 5) Метрики:
#    curl http://localhost:8081/internal/dlq/metrics
```

### Ограничения этапа 8C (осознанно НЕ сделано)

- **DLQ — это Kafka-топик**, а не БД: нет запросов «все записи с причиной
  X за сутки», только list последних N (до 200) + size. Для больших
  объёмов нужен экспорт DLQ в хранилище.
- **Replay не умеет «лечить» тело**: битый JSON не починить
  перепубликацией (это и показано сценарием оператора); редактирование
  записи в DLQ — за рамками (в реальном мире: инструмент с пересборкой
  сообщения).
- **Нет автоматического replay** по расписанию/условию — только явный
  операторский вызов (осознанно: авто-replay «всего из DLQ» — антипаттерн).
- **`replayed`-флаг в списке DLQ** — in-memory на время жизни процесса
  (UX-пометка, сбрасывается при рестарте); безопасность replay НЕ зависит
  от него — только от идемпотентности consumer'ов.
- **Drop при недоступной DLQ** (`mq.dlq.dropped`) — осознанный trade-off
  (см. выше); в проде такой drop должен быть критическим алертом.
- Метрики — Micrometer в `MeterRegistry` (по умолчанию
  `SimpleMeterRegistry`); вывоз в Prometheus/Grafana — этап 9.

### Критерии завершения этапа 8C

- [x] Одно некорректное сообщение не блокирует остальные события (E2E:
      valid-событие за poison'ом с той же key/partition обработано).
- [x] Все пять классов poison обработаны: invalid JSON, unknown
      eventType, schema violation, business rule violation, repeated
      processing failure (bounded retry -> RETRY_EXHAUSTED); non-retryable
      и unexpected — сразу DLQ.
- [x] После ограниченного числа попыток сообщение в DLQ; DLQ
      (`*.events.dlt`) отделена от основных топиков и не блокирует их;
      ack оригинала — после подтверждения записи в DLT.
- [x] Защита от недоступной DLQ: no-ack -> redelivery, затем drop + ack
      + метрика `mq.dlq.dropped` после лимита неудач (партиция живёт).
- [x] Безопасный replay: REST (список / точечный / все / метрики);
      replay не создаёт дублей и повторных компенсаций (E2E: два replay
      одного eventId -> один платёж, один маркер, один PaymentCompleted);
      запись остаётся в DLQ (append-only, аудит).
- [x] Метрики: размер DLQ (gauge), error rate, количество replay
      (операции/сообщения), повторно обработанные (DUPLICATE), drop'ы.
- [x] README: что такое poison message, почему нельзя бесконечно
      requeue, когда сообщение попадает в DLQ (таблица причин), как
      безопасно replay, риски replay.
- [x] Тесты: invalid JSON → DLQ; unknown eventType → DLQ; poison не
      блокирует поток; после replay событие обработано один раз; повторный
      replay — без дублей; метрики отражают DLQ; DLT-down сценарии.
- [x] Регрессия этапов 1-8B зелёная; без Docker-демона E2E-тесты
      корректно пропускаются.

## Этап 8D: контракт и версионирование событий (event contract and versioning)

Этапы 5–8C жили в мире «слабого» контракта: JSON-тело + заголовок
`x-event-type`, а схема события — в классе consumer'а, который компилировался
вместе с producer'ом (общий модуль `common`). Это удобно в монорепозитории,
но у такого контракта нет ответа на главный вопрос распределённых событий:

> **Производитель уже опубликовал событие новой формы, а часть consumer'ов
> ещё работает на старом коде. Что произойдёт?**

Этап 8D делает контракт явным: у каждого события есть **конверт**
(`eventId`, `eventType`, `eventVersion`, `occurredAt`, `correlationId`,
`payload`) и **версия схемы payload'а**, а consumer принимает **диапазон**
версий, а не одну «запечённую» форму.

### Конверт события (EventEnvelope)

Каждое сообщение в Kafka-топиках теперь имеет ОДНУ структуру:

```json
{
  "eventId": "6f0b1c2e-...",          // уникальный id события (идемпотентность, этап 6)
  "eventType": "OrderCreated",        // тип события; ДОЛЖЕН совпадать с x-event-type
  "eventVersion": 3,                  // версия СХЕМЫ payload'а (не «номер события»)
  "occurredAt": "2026-12-05T10:00:00Z", // когда событие произошло (ISO-8601)
  "correlationId": "corr-42",         // сквозной id сценария (опционально)
  "payload": {                        // ДАННЫЕ события — здесь и только здесь
    "orderId": "11111111-...",
    "customerId": "customer-1",
    "amount": 123.45,
    "productId": "product-1",
    "quantity": 2,
    "channel": "web"
  }
}
```

| Поле конверта | Обязательность | Зачем |
|---|---|---|
| `eventId` | да | идемпотентность (этап 6), диагностика, replay (8C) |
| `eventType` | да | дублирует заголовок `x-event-type` как самопроверку (несовпадение → DLQ) |
| `eventVersion` | да (у нового producer'а) | версия схемы payload'а — сердце версионирования |
| `occurredAt` | да | «когда случилось» ≠ «когда доставлено»; порядок/аналитика |
| `correlationId` | нет | трассировка сценария через сервисы |
| `payload` | да | данные события — схема конкретного `eventType` |

Схема события (поля payload'а) **не смешивается** с конвертом: поля конверта
одинаковы для всех типов, payload — уникален для каждого `eventType`.
Кодирование/декодирование — `EventEnvelopeCodec` (common):
`encode()` у producer'а, `decode()` → `validateEnvelope()` → `toEvent()`
у consumer'а.

### Версии событий (eventVersion)

`eventVersion` — это **версия схемы payload'а** (как мажорные версии API),
а не счётчик событий. Consumer «знает», какие версии он умеет читать, —
это **диапазон** `[oldest, current]`, описанный в реестре контрактов
`EventContracts` (common):

| eventType | Поддерживаемый диапазон | Что было в версиях |
|---|---|---|
| `OrderCreated` | 1..3 | v1: orderId, customerId, amount; v2: + productId, quantity; v3: + **channel (опционально)** |
| `PaymentCompleted` | 1..2 | v1: paymentId, orderId, amount; v2: + productId, quantity |
| `InventoryReserved` | 1..2 | v1: orderId; v2: + productId, quantity |
| `OrderPaid`, `OrderCancelled`, `OrderConfirmed`, `OrderFailed`, `PaymentRefunded`, `InventoryFailed` | 1..1 | первая (и пока единственная) версия |

Правила классификации входящей версии (`EventContracts.versionStatus`):

- версия **в диапазоне** → `SUPPORTED` — обрабатываем;
- версия **вне диапазона** (старше `oldest` или «из будущего» `> current`)
  → `UNSUPPORTED` — **reject**: сразу DLQ с причиной
  `UNSUPPORTED_EVENT_VERSION`, без retry (повтор той же записи ничего не
  изменит), с громким ERROR-логом: `OrderCreated eventVersion=99
  (supported 1..3)`;
- неизвестный `eventType` → `UNKNOWN_TYPE` — DLQ (этап 8C) — так старые
  consumer'ы «видят», что новый тип появился, а не молча проглатывают его;
- `eventVersion` **отсутствует** (записи эпохи 5–8C) → трактуем как
  старейшую версию — backward compatibility.

### Backward compatibility: что разрешено

Три способа эволюции, которые НЕ ломают существующих consumer'ов:

1. **Добавить ОПЦИОНАЛЬНОЕ поле** (и поднять `eventVersion`).
   Пример: `OrderCreated` v2 → v3, поле `channel`. Consumer v1/v2 читает
   сообщение v3 без изменений: отсутствующего в его схеме поля просто нет,
   новых обязательных требований не появилось, `eventVersion=3` внутри
   принятого диапазона. Правило: «новый producer может ПИСАТЬ больше,
   старый consumer — ЧИТАТЬ не меньше».
2. **Добавить НОВЫЙ `eventType`**.
   Пример: `OrderConfirmed` (v1) — фиксация happy path saga. Старые
   consumer'ы не знают этот тип и отправляют его в DLQ как
   `UNKNOWN_EVENT_TYPE` — это **не сбой** для них (их собственные типы
   обрабатываются как раньше), а сигнал оператору «появился новый тип —
   обновите consumer'ы».
3. **Добавить НОВУЮ `eventVersion`** в рамках пункта 1: consumer
   принимает диапазон `[oldest, current]`, поэтому сообщения старой версии
   (включая уже лежащие в топиках и DLQ) продолжают обрабатываться.
   Временна́я картина: producer'ы и consumer'ы обновляются НЕАТOMICНО —
   в любой момент в потоке живут сообщения нескольких версий, и все
   поддерживаются.

**Дополнительная совместимость:** `EventEnvelopeCodec.decode()` понимает и
новый конверт, и **старый плоский JSON** эпохи 5–8C (поля в теле, без
`payload`). Записи, опубликованные «до» этапа 8D и ещё лежащие в топиках
или DLT, consumer читает в legacy-режиме (`eventVersion` → старейшая
поддерживаемая). После того как такие сообщения устареют, режим можно
убрать осознанным breaking change'ом.

### Почему нельзя «просто» поменять тип поля

Сменить `amount: number` на `amount: string` (или `quantity: int` на
`enum`, или переименовать/удалить поле) — **breaking change**, потому что:

1. **Consumer'ы обновляются в разное время.** Producer уже публикует новую
   форму, а часть consumer'ов ещё на старом коде. Старый consumer
   десериализует новое тело в старый класс:
   - `BigDecimal amount` vs `"123.45"` — Jackson либо упадёт
     (SCHEMA_VIOLATION → DLQ → событие потеряно для бизнес-процесса),
     либо «тихо» ошибётся (напр., string→int truncation);
   - удалённое/переименованное поле → `null` → NPE в бизнес-логике или
     нарушение обязательной проверки;
   - а если старый consumer «случайно» прочитал — **тихая порча данных**
     (хуже всего из трёх вариантов).
2. **JSON без проверки схемы не защищает.** «Сообщение успешно
   десериализовалось» в JSON ≠ «схемы совместимы»: неизвестные поля
   игнорируются, отсутствующие становятся null — конфликт схем проявляется
   не на границе, а внутри бизнес-логики.
3. **Сообщения живут дольше деплоя.** Записи остаются в топиках (retention)
   и в DLQ (8C) — их будут читать consumer'ы, запущенные ЧЕРЕЗ неделю после
   деплоя producer'а.

Если типу нужно «стать другим», корректные пути (все — breaking change
с планом):

- **новое поле рядом со старым** (`amount` → + `amountCents: long`),
  dual read у consumer'ов, затем — выключение старого;
- **новый eventType** (`OrderCreated` → `OrderCreatedV2`) с миграцией
  consumer'ов;
- **dual write** на переходный период.

Поэтому правило этапа 8D: **поля только добавлять (опциональными),
удалять/переименовать/менять типы — нельзя без стратегии breaking change.**

### Как эволюционировать событие, не ломая consumer'ов (процедура)

1. Добавить **опциональное** поле в класс схемы (record + `null`),
   не трогая существующие поля.
2. Поднять `CURRENT_VERSION` события на 1.
3. Producer публикует события новой версии (конверт несёт
   `eventVersion=N+1`).
4. Проверить/расширить диапазон в `EventContracts`: `[oldest, current]`,
   где `current = N+1`; `oldest` — версия, которую читает САМЫЙ СТАРЫЙ
   consumer в проде (его НЕ трогаем — он принимает диапазон).
5. Деплоить consumer'ов с новым классом схемы (они читают и N, и N+1).
6. Только когда ВСЕ consumer'ы знают версию N+1, можно (осознанно, планом)
   поднять `oldest` — старые сообщения перестанут приниматься
   (`UNSUPPORTED_EVENT_VERSION` → DLQ). Шаг 6 — единственный момент, когда
   «ломается» что-то старое, и он управляемый.

### Обработка неизвестной версии: reject + DLQ + лог

Полная проверка входящего сообщения — `KafkaConsumerPipeline.processVersioned`
(общая для всех listener'ов, как и в 8C):

```
запись
 |
 v
[1] x-event-type из словаря?                  нет -> DLQ UNKNOWN_EVENT_TYPE
 v
[2] конверт: JSON-объект, payload — объект    нет  -> DLQ INVALID_JSON
 v
[3] контракт конверта: eventId/occurredAt
    обязательны, eventType == x-event-type    нарушение -> DLQ SCHEMA_VIOLATION
 v
[4] ВЕРСИЯ: eventVersion в [oldest, current]? нет  -> DLQ UNSUPPORTED_EVENT_VERSION
                                                  (reject, без retry, ERROR-лог)
 v
[5] payload -> класс схемы текущей версии     не сходится -> DLQ SCHEMA_VIOLATION
 v
[6] схема (обязательные поля) / бизнес-правила  нарушение -> DLQ SCHEMA_/BUSINESS_...
 v
[7] бизнес-операция (handler) + bounded retry (8C) -> успех/DLQ
```

Ключевое отличие от retry-ошибок: **несовместимая версия — не сбой
среды, а сбой контракта**. Повтор той же записи даст тот же результат,
поэтому retry отсутствует: запись сразу уходит в DLQ, событие **отклоняется**,
в логе — ERROR с поддерживаемым диапазоном; оператор видит в DLQ запись
и причину `UNSUPPORTED_EVENT_VERSION: OrderCreated eventVersion=99
(supported 1..3)`.

### Тесты этапа 8D (contract tests)

- **Producer публикует ожидаемую структуру** (`KafkaOrderEventPublisherTest`):
  тело — ровно конверт из 6 полей, данные в `payload`, мета не продублирована,
  `x-event-type` совпадает с `eventType`; новый тип `OrderConfirmed` — с v1.
- **Consumer читает текущую версию** (`EventEnvelopeCodecTest`,
  `KafkaConsumerPipelineTest`): `OrderCreated` v3 с `channel` обработан.
- **Consumer читает предыдущую версию**: v2 без `channel` и v1 без товара
  обработаны (диапазон [1, 3]); **legacy-плоский JSON** (5–8C) обработан.
- **Старый consumer не сломан опциональным полем**: событие v3 с `channel`
  читается без изменений классом схемы, у которого новых обязательных
  требований нет (отсутствующее поле → `null`).
- **Неизвестная версия → DLQ**: v99 и v0 → `UNSUPPORTED_EVENT_VERSION`,
  без retry, ERROR-лог с диапазоном.
- **Нарушение контракта → DLQ**: нет `eventId` / нет `occurredAt` /
  `eventType` ≠ `x-event-type` → `SCHEMA_VIOLATION`; не-JSON и
  `payload` не объект → `INVALID_JSON`.
- **Registry контрактов** (`EventContractsTest`): диапазоны всех типов,
  в-range/вне-range/null-версия/неизвестный тип.
- **События несут `eventVersion`** (фабрики): v1-фабрика → 1,
  v3-фабрика → 3; `OrderServiceTest`: создаётся заказ — событие с версией.

### Критерии завершения этапа 8D

- [x] Общий конверт `EventEnvelope` (eventId, eventType, eventVersion,
      occurredAt, correlationId, payload) — `common`, используется
      producer'ами (Kafka-режим: order/payment/inventory) и consumer'ами
      (один `processVersioned` в общем пайплайне).
- [x] `eventVersion` у ВСЕХ событий (record-поле + фабрики); текущие
      версии и диапазоны `[oldest, current]` — в `EventContracts`.
- [x] Backward-совместимая эволюция: добавление опционального поля
      (`OrderCreated` v3: `channel`), новый `eventType` (`OrderConfirmed`
      v1, публикуется по завершении happy path), новая `eventVersion`
      (диапазон версий у consumer'а).
- [x] Валидация входящих событий: конверт (обязательные поля,
      согласованность типа) → версия по контракту → payload по схеме.
- [x] Неизвестная/несовместимая версия: **reject** (без retry), DLQ
      (`UNSUPPORTED_EVENT_VERSION`), громкий ERROR-лог с диапазоном.
- [x] Старые плоские сообщения 5–8C читаются (legacy-режим decode) —
      backward compatibility «в поле» (в топиках/DLQ).
- [x] Contract-тесты: producer-структура; consumer читает текущую,
      предыдущую, старейшую и legacy-версии; consumer отклоняет
      несовместимую версию; нарушение контракта → DLQ; старый consumer
      не сломан опциональным полем.
- [x] README: конверт, версионирование, backward compatibility, почему
      нельзя менять тип поля, процедура эволюции без сломанных consumer'ов.
- [x] Регрессия этапов 1–8C зелёная (без Docker-демона E2E-тесты
      корректно пропускаются; unit/JVM-интеграция — зелёные).

### Ограничения этапа 8D (осознанно не сделано)

- **RabbitMQ-режим** публикует события без конверта (плоский JSON):
  версионирование введено в Kafka-пути (этапы 5–8C). Consumer'ы
  notification/audit в обоих режимах читают события по имени полей —
  опциональные поля их не ломают; полный конверт в RabbitMQ-режиме —
  кандидат на этап 10.
- **Нет schema-registry** (Avro/Protobuf/JSON Schema в Kafka Registry):
  контракт enforced кодом (`EventContracts` + Jackson) и тестами, а не
  брокером — осознанный выбор учебного масштаба (см. «Стек»).
- **`oldest` не поднимается автоматически**: даже когда все consumer'ы
  знают новую версию, старейшая остаётся поддерживаемой — сужение
  диапазона только осознанным решением (см. процедура, шаг 6).
- **Merging мета-полей при `toEvent`**: поля конверта «складываются» в
  payload перед десериализацией (классы схем несут мета-поля в себе).
  Альтернатива — отдельная обёртка-класс для payload — не усложняет
  учебный сценарий.

---

## Этап 8E: backpressure, конкурентность и нагрузочное тестирование

Этап 8C показал, что **битые** сообщения не должны вешать систему. Этап 8E
отвечает на другой вопрос: что происходит, когда система **здоровая, но
медленная** — и на неё обрушился большой поток. Медленный consumer не
«ломает» очередь — он **накапливает** её. Задание этапа:

1. искусственно замедлить `payment-service` (учебный «медленный consumer»);
2. ограничить параллелизм consumer'а (prefetch / max.poll.records / concurrency);
3. добавить метрики: processing time, queue depth, consumer lag,
   active consumers, error rate, retry rate;
4. нагрузочный сценарий: 1000 заказов → медленный payment-service →
   остановка одного consumer'а → восстановление;
5. показать: рост lag, rebalance, повторная доставка, отсутствие потерь
   и дублей.

### Метрики (Micrometer, actuator)

Объект `ConsumerMetrics` (common, `com.example.mq.common.metrics`) создаётся
НА СЕРВИС (тег `service` зафиксирован) и передаётся в пайплайны,
listener'ы и sampler'ы:

| Метрика | Тип | Теги | Что значит |
|---|---|---|---|
| `mq.consumer.process.time` | timer | service, event-type, result | время обработки ОДНОГО сообщения от получения до ack/DLT (включая bounded retry-задержки). result: success/error |
| `mq.consumer.lag` | gauge | service, topic, partition | **Kafka consumer lag** = endOffset − committedOffset (для каждой партиции) |
| `mq.queue.depth` | gauge | service, queue | **RabbitMQ**: ready-сообщений в очереди — аналог lag для AMQP |
| `mq.consumer.active` | gauge | service | активные consumer'ы: потоки listener'а (Rabbit) или члены consumer group (Kafka) |
| `mq.consumer.errors` | counter | service, type | ошибки обработки по типам (коды DLQ: retry_exhausted, non_retryable, schema_violation, poison, …) |
| `mq.consumer.retries` | counter | service | повторные попытки (in-memory retry / перепубликация в retry-очередь) |
| `mq.consumer.error.rate` | gauge | service | ошибок в минуту, скользящее окно 60с — «что происходит СЕЙЧАС» |
| `mq.consumer.retry.rate` | gauge | service | retry-попыток в минуту, скользящее окно 60с |

Два «семейства» источников:

- **таймеры и счётчики** пишутся прямо в линии обработки —
  `KafkaConsumerPipeline` (общий пайплайн, этап 8C) и
  `OrderCreatedListener` (RabbitMQ-путь payment-service);
- **gauge'и** (lag / queue depth / active consumers) заполняются
  периодическими sampler'ами с интервалом `app.mq.metrics.sampler-interval`
  (дефолт 15s):
  - `KafkaLagSampler` — Admin API Kafka: `listOffsets(latest)` −
    `listConsumerGroupOffsets` = lag; члены группы = active consumers;
  - `RabbitConsumerSampler` — AMQP `channel.messageCount(queue)` (глубина)
    и `SimpleMessageListenerContainer.getActiveConsumerCount()`.

Почему rate-метрики отдельно от counter'ов: counter — «сколько всего с
запуска», rate — «что происходит прямо сейчас». Спайк ошибок при сбое
шлюза виден в `error.rate` мгновенно, а не после накопления totals.

### Backpressure: как медленный consumer «давит обратно»

**Идея backpressure'а**: consumer не должен тянуть из брокера больше, чем
сможет обработать. Тогда перегрузка копится В БРОКЕРЕ (в его хранилище —
дешёвом и предсказуемом), а не в клиенте (в памяти процесса — дорогом).

**RabbitMQ — `prefetch` (basic.qos).** Брокер отдаёт одному consumer'у не
больше `prefetch` НЕПОДТВЕРЖДЁННЫХ (unacked) сообщений. При manual ack
(наш режим, этап 3) ack приходит только после обработки — значит,
одновременно «в полёте» у consumer'а не больше `prefetch` сообщений.
Медленный consumer ack'ит медленно → брокер перестаёт ему передавать →
новые сообщения ждут в очереди. Нагрузка на БД/шлюз ограничена:
`in-flight ≤ concurrency × prefetch`.

Наша настройка payment-service (application.yml, `spring.rabbitmq.listener.simple`):
`prefetch=10, concurrency=2, max-concurrency=4` — одновременно в работе
не больше 20..40 платежей, сколько бы тысяч ни скопилось в очереди.

**Kafka — `max.poll.records` + fetch-настройки + `concurrency`.** У Kafka
нет per-message qos — consumer сам решает, сколько записей забрать за
один `poll()`:

- `max.poll.records=50` — потолок записей за poll. Меньше — consumer чаще
  ack'ит (offset коммитится чаще, lag виден точнее, при падении меньше
  повторной работы), но больше накладных затрат на polling. Больше — выше
  пиковая пропускная способность, но между ack'ами consumer «держит»
  партицию дольше;
- `fetch.min.bytes=1` + `fetch.max.wait.ms=500` — брокер отдаёт данные
  сразу, но не чаще раза в 500 мс (плавный поток без мелкой частоты
  запросов); `max.partition.fetch.bytes=1MiB` — потолок на партицию;
- `concurrency=2` — два consumer-потока (см. ниже, «как выбрать»).

Offset коммитится только явным ack после обработки (manual, этап 5) —
поэтому «недообработанное» никогда не считается прочитанным: ни при
падеке, ни при rebalance сообщение не теряется, оно просто переживёт
повторную доставку (at-least-once).

### Consumer lag в Kafka (как мы его меряем)

`lag(partition) = endOffset(partition) − committedOffset(consumerGroup, partition)`

- `endOffset` — позиция, куда бы producer записал следующее сообщение
  (Admin API `listOffsets(latest)`);
- `committedOffset` — offset, который consumer group ЗАПОМНИЛ
  (у нас — только после успешной обработки, manual ack).

Lag = сколько сообщений ещё НЕ обработано этой группой. `KafkaLagSampler`
выбирает оба числа каждые `sampler-interval` (в демо/тестах — 500 мс) и
пишет в `mq.consumer.lag{topic, partition}`.

Как читать динамику:

| Lag | Что происходит |
|---|---|
| 0 | consumer успевает — поток обработан в реальном времени |
| медленно растёт | producer быстрее consumer (нормально при пике: backlog копится в Kafka, а не теряется) |
| быстро растёт | consumer упал / сильно замедлился / concurrency не хватает |
| падает к 0 | consumer «догоняет» — backlog сжигается, система вернулась в норму |

В RabbitMQ аналог — `mq.queue.depth` (ready-сообщения в очереди): то же
самое, измеренное на стороне брокера.

### Почему бесконечный retry опасен

Обманчивая идея: «не получилось — попробуй ещё, ещё и ещё». Почему это
ломает систему:

1. **Одно сообщение блокирует партицию/очередь** (head-of-line blocking).
   Kafka consumer обрабатывает записи партиции последовательно: если одно
   сообщение делает бесконечные повторы, ВСЕ последующие в этой партиции
   ждут. Система «здоровая по метрикам» и одновременно бесполезная.
2. **Retry-шторм при сбое зависимого сервиса**. Шлюз лежит 5 минут,
   consumer делает 500 попыток в секунду — он не лечит шлюз, а ещё и
   нагружает его (и себя) в момент, когда тот и так на грани.
3. **Нагрузка на БД неограниченна**: каждый retry — это запросы к БД
   (маркеры, платежи) без результата.
4. **Не видно проблему**: сообщения «висят в полёте» — ни в DLQ, ни в
   обработанных. Оператор не знает, сколько их и что с ними делать.

Наша стратегия (этапы 3, 8C, 8E): **bounded retry + DLQ + loud failure**.
Transient-ошибка → ограниченное число повторов с exponential backoff
(`max-retries=3`: 1s, 2s, 4s) → не помогло → DLQ с причиной
(`retry_exhausted`). DLQ-путь сам защищён лимитом (этап 8C:
`dlt.max-publish-failures`) — даже «битый DLT» не вешает партицию навсегда.
И все эти события видны: `mq.consumer.errors`, `mq.consumer.error.rate`,
`mq.dlq.*` (этап 8C). Bounded retry — это осознанная цена: мы МЕНЬШЕ
повторяем и ЛУЧШЕ видим.

### Как выбрать concurrency

**Kafka.** `concurrency` = число consumer-потоков; каждый поток
обрабатывает СВОЙ набор партиций. Правила:

1. **Не больше числа партиций**: партицию одновременно читает один
   consumer. `orders.events` имеет 3 партиции → `concurrency=4` даст один
   простаивающий поток (метрика `mq.consumer.active` это покажет: группа
   будет содержать 4 члена, а параллелизма больше 3 не станет).
2. **Меньше — если consumer медленнее producer'а и это НЕ проблема**:
   backlog всё равно уйдёт (lag растёт, потом падает), зато ниже пиковая
   нагрузка на БД. Нагрузка — это `concurrency × (объём работы на запись)`.
3. **Больше — только вместе с партициями**: если consumer стабильно не
   успевает (lag монотонно растёт), сначала поднимаем число партиций
   топика (только для НОВЫХ данных), потом — concurrency.
4. **Ключ (orderId) ограничивает реальное параллелизование** одного
   заказа, но не общего потока: разные заказы → разные партиции.

**RabbitMQ.** `concurrency` = потоки, `prefetch` = in-flight на поток.
Общая грань параллелизма = `concurrency × prefetch` — это и есть ваш
лимит одновременной нагрузки на БД. Если БД держит 50 параллельных
транзакций — настраиваем, например, `concurrency=5, prefetch=10`.

### Как не перегрузить БД

1. **Ограничьте in-flight** (prefetch/concurrency/max.poll.records) —
   главный рычаг: сколько максимум сообщений обрабатывается ОДНОВРЕМЕННО,
   неважно сколько накопилось в брокере.
2. **Не гонитесь за пиковой пропускной способностью в ущерб p99**:
   `max.poll.records=500` даст пик, но между ack'ами consumer «замораживается»
   на минуту, а при падении повторит 500 сообщений. `50` — разумный баланс.
3. **Измеряйте, не гадайте**: `mq.consumer.process.time` (p99 таймера)
   против `mq.consumer.lag`/`mq.queue.depth`: если p99 обработки ×
   in-flight < пропускной способности БД — вы в пределах.
4. **Backoff на retry** (exponential) не «дожимает» сбитую БД: 1s/2s/4s
   вместо 500 попыток в секунду.
5. **Отдельный пул БД для consumer'а** (если сервис и API делят
   datasource) — продвинутый приём, в учебном проекте пул общий, но
   in-flight-лимит уже изолирует consumer'овский трафик.

### Инженерия «медленного consumer'а»

`payment-service` умеет замедлять «платёжный шлюз» (PaymentSimulator,
этап 3 — сбои; этап 8E — задержка):

```bash
# замедлить: каждый платёж занимает 2000 мс (медленный consumer)
curl -X POST 'localhost:8081/internal/simulator/slowdown?ms=2000'

# посмотреть состояние симулятора
curl localhost:8081/internal/simulator/state
# -> {"gatewayDelayMs":2000,"gatewayDown":false,"declineAll":false}

# вернуть шлюз в норму
curl -X DELETE 'localhost:8081/internal/simulator/slowdown'
```

Задержка сидит внутри `PaymentSimulator.process()` — то есть в той же
точке, где в реальной системе был бы вызов внешнего платёжного API:
listener получает сообщение, платёжный сервис «думает» N мс, только потом
ack. Именно так ведёт себя медленный consumer в проде: он не «не
обрабатывает» — он обрабатывает МЕДЛЕННО.

### Нагрузочный сценарий: 1000 заказов → медленный payment → stop → start

Полный сценарий автоматизирован скриптом `scripts/load-test.sh`
(запускает broker'ы и оба сервиса сам, делает всё, что описано ниже):

```bash
./scripts/load-test.sh                 # N=1000, SLOW_MS=500, STOP_WAVE=100
N=200 SLOW_MS=2000 ./scripts/load-test.sh   # свой режим (быстрее)
```

Пошагово (ручной режим, для понимания):

1. **Поднять окружение (Kafka-режим):**
   ```bash
   docker compose --profile postgres --profile kafka up -d
   mvn -pl order-service  spring-boot:run -Dspring-boot.run.profiles=kafka &
   mvn -pl payment-service spring-boot:run -Dspring-boot.run.profiles=kafka &
   ```
2. **Замедлить consumer**: `curl -X POST 'localhost:8081/internal/simulator/slowdown?ms=2000'`.
3. **Нагрузить**: 1000 заказов через REST order-service
   (`POST /api/orders`) — outbox (этап 7) публикует 1000 OrderCreated
   в `orders.events`.
4. **Наблюдать**: `curl localhost:8081/actuator/metrics/mq.consumer.lag` —
   lag РАСТЁТ (payment не успевает: 2 потока × 2000 мс/платёж = 1 платёж/с
   на поток, а приходит ~10/с). Сообщения НЕ теряются — они ждут в Kafka.
   `mq.consumer.process.time` показывает ~2 с на сообщение.
5. **Дождаться догоняния**: producer остановился, consumer «сжигает»
   backlog: lag плавно падает к 0. Все 1000 платежей COMPLETED.
6. **Остановить consumer** (kill payment-service). Создать ещё 100 заказов —
   они копятся в Kafka (никому не доставлены).
7. **Восстановить consumer** (запустить payment-service снова).
   Uncommitted offsets → все 100 событий доставлены повторно (at-least-once)
   и обработаны. Lag снова 0. Дублей нет (идемпотентность, этап 6:
   eventId-маркер + unique(order_id)).
8. **Сводка метрик**: `process.time.count ≈ 1100`, `errors=0`,
   `retry.rate=0` (если не включать сбои). Для error rate:
   `POST /internal/simulator/fail-all` → те же заказы уйдут в
   `orders.events.dlt` после bounded retry, `mq.consumer.error.rate`
   поднимется (и опадёт после `DELETE /internal/simulator/fail-all`).

Что показано сценарием:

- **медленный consumer** → рост lag, а не потеря/краш (backpressure);
- **rebalance** (stop/start, смена участников группы) → повторная
  доставка, идемпотентность гасит дубли;
- **большой поток** (1000+) → система копит и сжигает backlog, БД не
  перегружена (in-flight ограничен);
- **метрики** отражают всё: lag, queue depth, processing time, error/retry rate.

### Тесты этапа 8E

**Unit (без Docker, всегда зелёные):**

- `ConsumerMetricsTest` (common, 8 тестов): timer processing time с
  тегами event-type/result; lag-gauge по партиции + totalLag (и clamp
  отрицательного lag); queue-depth gauge; active consumers; counters
  errors/retries; rate-метрики (скользящее окно); независимость
  error/retry rate.
- `OrderCreatedListenerMetricsTest` (payment, 6 тестов): RabbitMQ-путь
  пишет те же метрики — success → timer{result=success}; transient →
  `mq.consumer.retries++` (доставка закрывается success — переложили);
  retry-исчерпание → errors{type=retry_exhausted}; non-retryable →
  errors{type=non_retryable}; poison → errors{type=poison}; БД-сбой →
  retry.
- `PaymentSimulator.slowDown()` — сам механизм замедления покрыт
  интеграционным тестом ниже (50 мс/платёж).

**E2E (Testcontainers: Kafka + Postgres; без Docker пропускаются):**

- `BackpressureIntegrationTest` (payment, 4 теста):
  1. `slowConsumer_backlogBuildsAndDrains_noMessageLoss` — шлюз 50 мс,
     150 заказов: lag был > 0 (backlog копился), все 150 COMPLETED
     (без потерь), в конце lag = 0 (consumer догнал);
  2. `consumerStopped_noLoss_recoversAfterRestart` — container listener'а
     остановлен (аналог упавшего процесса/ребаланса), 5 заказов
     опубликовано — lag растёт, ничего не обработано; container запущен
     обратно — все 5 доставлены повторно и обработаны, lag = 0;
  3. `redeliveredEvent_processedOnce_noDuplicates` — одно и то же
     событие (один eventId) доставлено 3 раза: ровно 1 платёж, 1 маркер,
     1 PaymentCompleted, DLT пуста;
  4. `gatewayDown_errorsGoToDlt_errorRateMetricRises` — сбой шлюза:
     события после bounded retry в DLT, `mq.consumer.errors ≥ N`,
     `mq.consumer.error.rate > 0` (rate-метрика отражает текущий поток
     ошибок), платежей не создано.

### Как запустить

```bash
# 1) broker'ы (Kafka-режим)
docker compose --profile postgres --profile kafka up -d

# 2) сервисы (Kafka-режим, метрики на :8081)
mvn -pl order-service  spring-boot:run -Dspring-boot.run.profiles=kafka &
mvn -pl payment-service spring-boot:run -Dspring-boot.run.profiles=kafka &

# 3) метрики
curl -s localhost:8081/actuator/metrics/mq.consumer.lag
curl -s localhost:8081/actuator/metrics/mq.consumer.process.time.count
curl -s localhost:8081/actuator/metrics/mq.consumer.error.rate
curl -s localhost:8081/actuator/metrics/mq.consumer.retry.rate

# 4) медленный consumer + нагрузка (или целиком: ./scripts/load-test.sh)
curl -X POST 'localhost:8081/internal/simulator/slowdown?ms=2000'
curl -X POST localhost:8080/api/orders -H 'Content-Type: application/json' \
  -d '{"customerId":"c1","productId":"p1","amount":100,"quantity":1,"channel":"web"}'
# наблюдение: lag растёт -> падает к 0 -> COMPLETED += 1
```

### Критерии завершения этапа 8E

- [x] `payment-service` искусственно замедляется (шлюз N мс/операция,
      REST-управление + метка в симуляторе).
- [x] Ограничение параллелизма: RabbitMQ `prefetch`/`concurrency`/
      `max-concurrency`; Kafka `max.poll.records`/fetch-настройки/
      `concurrency` (свойства `app.mq.consumer.*`, подхватываются config'ами).
- [x] Метрики: processing time, queue depth, consumer lag,
      active consumers, error rate, retry rate (Micrometer, actuator).
- [x] Нагрузочный сценарий 1000 заказов: медленный payment-service,
      остановка consumer'а, восстановление (`scripts/load-test.sh` +
      ручной сценарий выше).
- [x] Демонстрация: медленный consumer -> рост lag и догоняние;
      stop/start -> rebalance и повторная доставка; bounded retry ->
      error rate; дубли -> один бизнес-эффект.
- [x] Тесты: медленный consumer не теряет сообщения; остановленный
      consumer не теряет сообщения; восстановленный продолжает
      обработку; повторная доставка не создаёт дублей; метрики
      отражают lag и error rate.
- [x] Регрессия этапов 1–8D зелёная (E2E без Docker-демона пропускаются,
      unit/JVM-интеграция — зелёные).

### Ограничения этапа 8E (осознанно не сделано)

- **Meters без Prometheus/Grafana**: метрики в actuator'е (JSON);
  экспорт в Prometheus и дашборды — кандидат на этап 10 (observability).
- **`KafkaLagSampler` меряет одну consumer group** (ту, для которой
  создан). Другие группы сервиса — та же схема, один bean на группу.
- **Гранулярность rate-окна 1 с** (60 buckets): для демо/учёбы достаточно;
  в проде окно и разбивку настроят под реальные пиковые потоки.
- **Скрипт нагрузки — bash без jq**: парсит gauge-метрики по строке
  (первая value в партиции). Для многопартиционных топиков в проде
  суммируют все partitions (в коде `totalLag()` уже так).
- **Load-test скрипт управляет сервисами сам** (запускает через maven):
  порты 8080/8081 должны быть свободны; альтернатива — запустить сервисы
  вручную и выполнять шаги сценария по одному (см. «Нагрузочный
  сценарий», ручной режим).

---

## Этап 8F: recovery, replay и восстановление после сбоев

Этап 8C показал, что **битые** сообщения не вешают систему (DLT + replay).
Этап 8F отвечает на финальный вопрос надёжности: **что происходит, когда
«лежат» сами компоненты — consumer'ы, producer'ы, Kafka, PostgreSQL —
и как восстановить работу без потери и дублирования бизнес-эффектов**.

Ключевое понимание: **новая транспортная «магия» не нужна**. Каждая
надёжная деталь уже существует с этапов 5–8B (manual commit +
`auto.offset.reset=earliest`, `acks=all`, идемпотентность по `eventId`,
outbox, DLT). Этап 8F:

1. **доказывает** сценарии восстановления E2E-тестами (Testcontainers:
   реальные перезапуски Kafka/PostgreSQL/процессов);
2. **даёт оператору инструменты**: сводку восстановления
   (`/internal/recovery`), replay необработанных outbox-записей
   (`/internal/outbox/replay`), outbox-метрики;
3. **пишет runbook**: `docs/RUNBOOK-8F.md` — что делать, когда растёт
   lag, когда DLQ не пуст, когда упал Kafka/БД и как безопасно
   replay'ить.

### Почему replay безопасен (одна строка)

Delivery — **at-least-once** (offset коммитится после обработки; outbox
публикует, пока брокер не подтвердит), а consumer'ы **идемпотентны по
`eventId`** (маркеры `processed_*_events` + бизнес-ключи, этап 6).
Replay = «ещё одна доставка того же `eventId`» → дубль гасит маркер.
Единственное правило: **`eventId` при републикации не меняется**.

### Сценарии восстановления (что доказывают тесты)

| # | Сбой | Что происходит (проект переживает) | Восстановление |
|---|---|---|---|
| 1 | **Рестарт consumer'а** (процесс) | Сообщения копятся в Kafka (lag); offset закоммичен до рестарта | Запуск процесса → чтение с закоммиченного offset. **Без потерь и дублей** (тест `consumerRestart_…`) |
| 2 | **Рестарт order-service** (producer + outbox) | Заказы в БД, PENDING-записи outbox лежат в таблице | Запуск → relay допубликует накопленное. **Без потерь и дублей** (тест `processRestart_consumerAndProducer_…`) |
| 3 | **Сбой/рестарт Kafka** | Outbox-события **не теряются** (лежат в таблице, PENDING→FAILED с backoff); consumer'ы падают с ошибками | Брокер вернулся → relay/replay допубликует; consumer'ы продолжают с offset'а. **Без потерь и дублей** (тесты `kafkaRestart_…`, `kafkaDown_outboxNotLost_…`) |
| 4 | **Сбой PostgreSQL** (у consumer'а) | Ошибка БД — transient: bounded retry → **DLT** (RETRY_EXHAUSTED), ack'ится, партиция не виснет | БД вернулась → **replay из DLT** → ровно один бизнес-эффект (тест `postgresRestart_…`). У order-service: `POST /orders` → 5xx, транзакция (заказ+outbox) катится целиком — **нет «фантомного события без заказа»** (тест `postgresDown_noPhantomRows_…`) |
| 5 | **Потеря контакта с брокером** (короткая) | Kafka-клиент сам переподключается; rebalance → возможна краткая повторная доставка | Идемпотентность гасит; lag → 0 сам (описано в runbook, поведение клиента Kafka) |

### Что нового (артефакты этапа)

**1. Сводка восстановления — `GET /internal/recovery` (Kafka-режим, любой сервис).**

`common` → `recovery/RecoveryController`: процесс (`service`, `startedAt`,
`uptimeSeconds`), размеры всех DLT сервиса, и **компоненты** через
расширяемый `RecoveryStatusProvider` (order-service регистрирует `outbox`:
pending/failed/oldestPendingAt/relayPaused/lastPublishAt/publishFailures/replay).
При недоступной БД значения `null` — сам по себе сигнал «БД мёртва».

**2. Replay из outbox — order-service (этап 7 дал «мёртвые руки», 8F — операторский инструмент).**

- `GET /internal/outbox/status` — сколько PENDING/FAILED, когда был
  последний publish, paused ли relay;
- `GET /internal/outbox/records?limit=N` — необработанные записи (id,
  aggregateId, eventType, retryCount, превью payload);
- `POST /internal/outbox/replay`, body `{"ids": [42], "includeFailed": false}`:
  - PENDING — всегда (в обход backoff — осознанное действие оператора);
  - FAILED — только с `includeFailed=true` (защита от «всё подряд»);
  - PROCESSED — пропускаются (повторный replay — no-op);
  - `eventId` в payload не меняется → consumer идемпотентен;
  - при сбое публикации PENDING возвращается в retry-цикл relay'а,
    FAILED остаётся FAILED.

`OutboxReplayer` (order-service → outbox) + `OutboxReplayResult`.

**3. Метрики восстановления (Micrometer, actuator `/actuator/metrics`).**

| Метрика | Тип | Смысл |
|---|---|---|
| `mq.recovery.starts` | counter | 1 на время жизни процесса (сброс при рестарте — сам «сигнал рестарта» для Prometheus) |
| `mq.recovery.uptime.seconds` | gauge | аптайм процесса |
| `mq.outbox.pending` / `mq.outbox.failed` | gauge | накопление в outbox (null при мёртвой БД) |
| `mq.outbox.last.publish.seconds` | gauge | когда relay последний раз дошёл до брокера |
| `mq.outbox.publish.failures` | counter | неудачные публикации relay'а (брокер/сериализация) |
| `mq.outbox.replay.operations` / `.records` / `.failed` | counter | активность операторского replay |

**4. Runbook** — `docs/RUNBOOK-8F.md`: пульт восстановления (endpoint'ы +
метрики), ситуации (lag растёт / DLQ не пуст / Kafka упал / БД упала /
потеря контакта), плановые рестарты, безопасный порядок replay (DLT и
outbox), «чего НЕ делать» (сброс offset'ов, смена eventId, удаление DLT),
чек-лист «всё восстановилось».

### Тесты этапа 8F

Fast (без Docker, запускаются всегда):

- **common** → `RecoveryMetricsTest` (7): `mq.recovery.starts`/uptime,
  outbox-метрики (replay-счётчики, publish-сбои, last-publish, gauges),
  сводка восстановления (с/без DLQ и компонентов);
- **order-service** → `OutboxReplayerTest` (11): replay PENDING в
  порядке id, replay по id, future-backoff не ждётся, FAILED — только
  с includeFailed, повторный replay — no-op (idempotent), битый payload
  → FAILED, publish-сбой (PENDING → retry-цикл, FAILED → остаётся),
  replay-метрики.

E2E (Testcontainers: `apache/kafka:3.7.0` + `postgres:16-alpine`,
пропускаются без Docker-демона):

- **payment-service** → `RecoveryIntegrationTest` (6):
  - `consumerRestart_noEventLoss` — рестарт consumer-контейнера: все
    события доставлены (заказы PAID, PaymentCompleted в топике);
  - `consumerRestart_noDuplicates` — ровно один платёж/маркер/PaymentCompleted;
  - `processRestart_consumerAndProducer_noLossNoDuplicates` — упали
    payment-service И order-service: после рестарта без потерь и дублей;
  - `kafkaRestart_noLossNoDuplicates` — рестарт Kafka: из outbox
    допубликовано всё, дублей нет (eventId);
  - `postgresRestart_noLoss_dlqReplayProcessesExactlyOnce` — БД
    consumer'а упала: события в DLT (RETRY_EXHAUSTED), после
    восстановления — replay из DLT → ровно один платёж;
  - `recoverySummary_endpointAndMetrics` — `/internal/recovery` +
    `mq.recovery.uptime.seconds`.
- **order-service** → `OutboxReplayIntegrationTest` (5):
  - `kafkaDown_outboxNotLost_replayAfterRecovery_publishes` — брокер
    мёртв: запись доходит до FAILED, но payload с eventId цел; сводка
    видит failed>0; replay (includeFailed) → PAID, событие ровно одно;
  - `repeatReplay_isIdempotent_noDuplicates` — второй replay:
    requested=0, новых публикаций нет, бизнес-состояние не изменилось;
  - `pendingRecord_replayById_bypassesBackoff` — relay «лежит» (пауза),
    оператор видит запись в `/records` и точечный replay [id];
  - `postgresDown_noPhantomRows_newOrderWorksAfterRecovery` — БД мёртва:
    POST → 5xx, заказа и outbox-записи НЕТ; после восстановления — штатно;
  - `recoverySummary_healthyState_andMetricsExposed` — сводка с outbox-
    компонентом и recovery-метрики в actuator'е.

### Запуск и проверка (Kafka-режим)

```bash
# инфраструктура (Kafka + PostgreSQL):
docker compose -f infra/docker-compose-kafka.yml up -d

# сервисы (5 терминалов) с Kafka-профилем:
#   order 8080, payment 8081, inventory 8082, notification 8083, audit 8084
mvn -pl order-service spring-boot:run -Dspring-boot.run.profiles=kafka
# …остальные аналогично (см. «Запуск» и «Этап 8E»)

# «пульт восстановления»:
curl -s localhost:8081/internal/recovery | jq .        # процесс + DLT
curl -s localhost:8080/internal/outbox/status | jq .   # outbox order-service
curl -s localhost:8080/internal/outbox/records | jq .  # необработанные

# операторский replay:
curl -s -X POST localhost:8080/internal/outbox/replay -H 'Content-Type: application/json' \
  -d '{"includeFailed": true}'                          # outbox: всё
curl -s -X POST localhost:8081/internal/dlq/orders.events.dlt/replay \
  -H 'Content-Type: application/json' -d '{"eventIds": []}'  # DLT: всё

# метрики:
curl -s localhost:8080/actuator/metrics/mq.outbox.pending | jq .
curl -s localhost:8081/actuator/metrics/mq.recovery.uptime.seconds | jq .
```

Пошаговые сценарии (lag, DLQ, сбой Kafka, сбой БД, рестарты) — в
`docs/RUNBOOK-8F.md`.

### Ограничения этапа 8F (осознанно НЕ сделано)

- **DLT не чистится после replay** (append-only, как и в 8C): replay-
  статус хранится в поле `replayed` записи; «закрытие инцидента» —
  решение оператора (архивирование/отдельная таблица инцидентов —
  кандидат на этап 10).
- **Outbox replay и relay могут работать параллельно**: одна PENDING-
  запись могут опубликовать оба (at-least-once) — дубль гасит
  consumer-идемпотентность; пауза relay (`/internal/outbox/relay/pause`)
  для «чистого» операторского replay существует.
- **RabbitMQ-режим восстановления** не покрывается (там нет outbox/DLT-
  replay — очередь брокера есть единственное место хранения событий).
- **Автоматический replay** (например, «DLT не пуст и причина
  RETRY_EXHAUSTED → replay сами») не сделан: это действие оператора
  (runbook), авто-реплей битых записей опасен (рекурсия ошибок).
- **Алертинг** (Prometheus rules,PagerDuty) — не здесь: метрики готовы,
  правила — за рамками учебного проекта.

### Критерии завершения этапа 8F

- [x] Сценарии восстановления покрыты E2E-тестами: рестарт consumer'а
  (без потерь/дублей), рестарт producer'а (outbox), сбой/рестарт Kafka
  (события из outbox допубликованы, дублей нет), сбой PostgreSQL
  (DLT + replay из DLT ровно один раз; атомарность «заказ+outbox»),
  потеря контакта с брокером (описано + поведение клиента);
- [x] DLQ-replay (8C) проверен на безопасность: повторный replay —
  no-op, бизнес-эффект один;
- [x] Новый replay для необработанных outbox-записей: PENDING всегда,
  FAILED — только с подтверждением, точечный по id; повторный replay —
  без дублей (idempotent);
- [x] Идентичность replay: `eventId` не меняется, дубль гасит маркер
  consumer'а (доказано E2E);
- [x] Метрики восстановления: `mq.recovery.*`, `mq.outbox.*` (pending,
  failed, last.publish, publish.failures, replay.*);
- [x] Сводка восстановления `GET /internal/recovery` (процесс + DLT +
  компоненты) + `/internal/outbox/status|records|replay`;
- [x] Runbook `docs/RUNBOOK-8F.md`: lag, DLQ, сбой Kafka, сбой БД,
  рестарты, безопасный replay, «чего не делать», чек-лист;
- [x] Fast-тесты зелёные (RecoveryMetricsTest, OutboxReplayerTest +
  все прежние); E2E-тесты с Docker-условием.

---

## Этап 9: наблюдаемость — метрики, correlationId, Prometheus, Grafana

### Зачем

Этапы 2–8 дали надёжность (retry/DLQ/outbox/idempotency), но оператору
нужен ответ на вопросы **до** инцидента: «сообщения обрабатываются?»,
«накопился ли lag?», «куда делось сообщение с таким correlationId?». Событийные
системы нельзя отлаживать по одному сервису — трассируется **поток событий**:
HTTP-запрос → заказ → события → обработчики. Поэтому этап 9 даёт:

1. **correlationId** — один идентификатор сквозного сценария, который живёт в
   HTTP-заголовке, AMQP-заголовке, Kafka-заголовке, JSON-конверте события и в
   строках логов (MDC). По нему из логов любого сервиса вытаскивается весь путь
   одного заказа.
2. **Метрики (Micrometer)** — счётчики и гейджи, общие для всех сервисов,
   с тегами `service`/`destination`/`outcome`. Метрики — это данные, а не логи:
   по ним строят графики и алерты.
3. **Prometheus + Grafana** — сбор и визуализация через профиль Docker Compose
   `observability`; дашборд `MQ Observability` provisions'ится автоматически.

### correlationId: откуда берётся и куда течёт

```
HTTP-клиент ──X-Correlation-Id──▶ CorrelationIdFilter (каждый сервис)
   │ нет заголовка → сервис генерирует UUID и возвращает его в ответе
   ▼
MDC {correlationId=...} на время запроса → логback-паттерн печатает [cid:...]
   ▼
Производитель пишет correlationId в:
  • Kafka-заголовок  x-correlation-id
  • AMQP-заголовок   correlationId
  • JSON-конверт события (поле correlationId) — запасной канал для replay/DLQ
   ▼
Потребитель: CorrelationContext.fromKafka()/fromRabbit()
  приоритет: заголовок брокера → JSON-конверт → null (лог без cid)
  → MDC на время обработки (finally обязательно: поток listener'а переиспользуется)
```

Ключевые классы (модуль `common`):

- `observation.CorrelationContext` — MDC: `begin/end/current`, `fromKafka`,
  `fromRabbit`, `fromJson` (мягкий парсер — битый JSON не ломает обработку);
- `observation.CorrelationIdFilter` — HTTP-фильтр (авторегистрация через
  `ObservabilityAutoConfiguration`, `@ConditionalOnWebApplication`);
- `logback-spring.xml` — общий паттерн
  `... [cid:%X{correlationId:-}] ...`: одна строка лога несёт сервис,
  поток и correlationId.

Имена заголовков зафиксированы: `KafkaConstants.CORRELATION_ID_HEADER =
"x-correlation-id"`, `RabbitConstants.CORRELATION_ID_HEADER = "correlationId"`,
HTTP `X-Correlation-Id`.

### Метрики (имена, теги, кто пишет)

| Метрика | Тип | Теги | Пишет |
|---|---|---|---|
| `mq.consumer.messages.received` | counter | `service`, `queue`\|`topic` | каждый consumer при получении сообщения |
| `mq.consumer.processed` | counter | + `outcome` = success / duplicate / retried / dlq_non_retryable / dlq_retry_exhausted / dlq_poison / dlq_shutdown / dlq_other | ровно один раз на сообщение (успех или DLQ) |
| `mq.consumer.process.time` | timer | `event_type`, `result` | длительность обработки |
| `mq.consumer.errors` | counter | `error_type` = transient / non_retryable / poison / unexpected | ошибки обработки |
| `mq.consumer.retries` | counter | | retry (AMQP requeue / Kafka reprocess) |
| `mq.consumer.active` | gauge | | активные AMQP-коннекты (RabbitConsumerSampler) |
| `mq.queue.depth` | gauge | `queue` | глубина очереди RabbitMQ (queue.info) |
| `mq.kafka.lag` | gauge | `topic`, `partition` | consumer lag Kafka (конец-локальный offset) |
| `mq.producer.messages.sent` | counter | `service`, `destination` | только после подтверждения брокера (confirm / Kafka acks) |
| `mq.dlq.events` | counter | `topic`\|`queue`, `reason` | прилетевшие в DLQ/DLT сообщения (8C/8F) |
| `mq.dlq.size` | gauge | `topic` | размер DLT Kafka (8F) |
| `mq.outbox.pending / .failed / .last.publish / .publish.failures / .replay.*` | | | outbox (этап 7/8F) |
| `mq.recovery.*` | | | uptime, DLT (8F) |

Сэмплеры (всплеск — раз в 15 с, `@EnableScheduling` в сервисах):

- `KafkaLagSampler` — lag по партициям (только Kafka-режим);
- `RabbitConsumerSampler` — `mq.queue.depth` + `mq.consumer.active` (только
  Rabbit-режим). Оба пишут в ConsumerMetrics сервиса; сбой брокера — только
  WARN-лог, метрики не обновляются (значение «застывает» — само по себе
  сигнал: свежесамплы отсутствуют).

**Принцип:** producer-метрики растут только после подтверждения брокера
(нет «отправлено, но потеряно»), consumer `recordProcessed` вызывается ровно
один раз на сообщение — поэтому `received = success + duplicate + retried +
всё, что в DLQ`, и любой разрыв равенства — инцидент.

### Запуск: Prometheus + Grafana (профиль `observability`)

```bash
# 1. инфраструктура (всё) + наблюдаемость:
docker compose --profile postgres --profile rabbitmq --profile observability up -d
# (Kafka-режим: --profile kafka вместо --profile rabbitmq)

# 2. сервисы — как обычно (5 терминалов или background),
#    метрики уже в application.yml: /actuator/prometheus открыт во всех 5.

# 3. открыть:
#    Grafana:      http://localhost:3000   (admin / admin)
#    Prometheus:   http://localhost:9090  (Targets — все 5 сервисов UP)
```

Всё конфигурируется файлами (без UI):

- `infra/observability/prometheus.yml` — 5 job'ов
  (`host.docker.internal:8080..8084`, интервал 10 с);
- `infra/observability/grafana/provisioning/...` — datasource Prometheus
  и дашборд `infra/observability/grafana/dashboards/mq-observability.json`
  (13 панелей) провиженся автоматически — после старта Grafana он уже
  на вкладке Dashboards.

Сервисы работают на хосте (не в Docker), поэтому targets используют
`host.docker.internal` — на macOS/Windows это работает из коробки; на Linux
добавьте в `/etc/hosts`: `127.0.0.1 host.docker.internal`.

### Что смотреть (дежурный минимум)

Grafana-дашборд **MQ Observability**:

1. **Received / Sent rate** (по сервисам и destinations) — «пульс» системы:
   если received упал при живом producer'е — consumer-проблема;
2. **Processed by outcome** — доля success; рост duplicate/retried —
   идемпотентность справляется, но есть дубли/повторы;
3. **Errors + DLQ events by reason** — любые не-ноль здесь — инцидент;
4. **Processing time (p50/p95)** — деградация производительности;
5. **Kafka lag (по партициям)** — единственный надёжный индикатор
   «успевает ли consumer» в Kafka-режиме; рост во времени = consumer не
   успевает (backpressure, 8E) или упал;
6. **Queue depth + Active consumers** — то же для RabbitMQ; depth растёт,
   а consumers = 0 — listener-контейнер умер/не поднялся;
7. **Outbox pending/failed** — producer не может отдать события в Kafka.

Prometheus-запросы (http://localhost:9090 → Graph):

```promql
# события/сек по сервисам
sum by (service) (rate(mq_consumer_messages_received_total[1m]))
# lag по партициям
topk(5, mq_kafka_lag)
# глубина очередей
topk(5, mq_queue_depth)
# DLQ-события (причина — в теге reason)
sum by (reason) (increase(mq_dlq_events_total[5m]))
# доля дублей (идемпотентность срабатывает)
sum(rate(mq_consumer_processed_total{outcome="duplicate"}[1m]))
  / sum(rate(mq_consumer_processed_total[1m]))
```

Логи: в любой строке каждого сервиса есть `[cid:<id>]`; один и тот же id
будет в HTTP-логe order-service, в логе publisher'а, в логе consumer'а
payment/inventory/notification/audit — так читается весь путь заказа:

```bash
# из консоли/файлов логов (сервисы поднимаются в консоли):
#   grep "cid:1f9c..." order-service.log payment-service.log ...
# или из тестов: E2E ObservabilityIntegrationTest ловит логи ListAppender'ом
#   и утверждает, что строки обработчика несут correlationId.
```

### Поведение при деградации

- **Grafana/Prometheus не запущены** — сервисы не знают и не нуждаются: метрики
  живут в JVM, `/actuator/prometheus` просто не запрашивается. Наблюдаемость
  — опциональная периферия (профиль compose), ядро (брокер + БД) не
  затрагивается;
- **брокер недоступен** — сэмплеры пишут WARN (не exception-шторм),
  gauge-метрики застывают на последнем значении; `mq.producer.messages.sent`
  не растёт (нет confirm'ов), `mq.consumer.errors`/retries растут;
- **MDC-утечка невозможна по построению**: `CorrelationContext.end()` в
  `finally` во всех listeners (AMQP- и Kafka-пайплайне) и в HTTP-фильтре;
- **битый correlationId в сообщении** — `fromJson` возвращает null (мягкий
  парсер), сообщение обрабатывается как без cid.

### Тесты этапа 9

Unit (без Docker):

- `common/.../observation/CorrelationContextTest` — fromKafka (заголовок,
  JSON-fallback, null), fromRabbit (то же), fromJson (битый JSON → null),
  MDC begin/end/current;
- `common/.../observation/CorrelationIdFilterTest` — возврат клиентского id,
  генерация UUID, MDC очищен после ошибки;
- `common/.../metrics/ProducerMetricsTest` — счётчики по destination,
  тег service + description (для Grafana-легенд);
- `common/.../dlq/KafkaConsumerPipelineTest` — +3: Kafka-заголовок → MDC +
  `received`; нет заголовка → JSON-fallback; MDC очищен после ошибки;
- `order-service .../KafkaOrderEventPublisherTest` — заголовок
  `x-correlation-id` у исходящего + `sent` после ack;
- `payment-service .../OrderCreatedListenerTest` — +3: AMQP-заголовок → MDC
  во время обработки и очищен после; fallback в JSON; MDC после ошибки.

E2E (Testcontainers, пропускаются без Docker-демона):

- `payment-service .../api/ObservabilityIntegrationTest` — полный цикл:
  HTTP `X-Correlation-Id` (возврат/генерация), AMQP-заголовок проносит cid до
  уходящего PaymentCompleted, строки логов содержат cid, `/actuator/prometheus`
  отдаёт `mq_consumer_messages_received_total`, `mq_consumer_processed_total
  {outcome="success"}`, `mq_producer_messages_sent_total`.

### Критерии завершения этапа 9

- [x] correlationId во всех сервисах: HTTP-фильтр (возврат/генерация),
  Kafka-заголовок `x-correlation-id`, AMQP-заголовок `correlationId`,
  JSON-конверт, MDC + логback-паттерн `[cid:...]`, очистка в `finally`;
- [x] Логирование жизненного цикла сообщения: получение (received +
  INFO с attempt/eventId/cid), начало обработки, успех, ошибка, retry,
  DLQ (reason), duplicate — во всех 5 сервисах;
- [x] Метрики: sent (только после подтверждения), received, processed
  (outcome), errors (type), retries, DLQ (events+size), processing time,
  Kafka lag, queue depth + active consumers — общие классы в `common`,
  теги service/destination/outcome/reason;
- [x] Prometheus + Grafana в `docker compose --profile observability`;
  targets для всех 5 сервисов, datasource + дашборд провишены файлами;
- [x] `/actuator/prometheus` открыт во всех сервисах;
- [x] Тесты: correlationId (Rabbit/Kafka/HTTP/логи/MDC-fallback/очистка),
  рост метрик при success/error/retry/DLQ/lag (unit + E2E);
- [x] Весь прежний набор тестов зелёный.

---

**Этап 9 завершён.** Дальше: **этап 10 — финальный учебный инцидент**
(раздел ниже).

---

## Этап 10: финальный учебный инцидент — инцидент, который можно повторить

Финальная цель: система переживает **целый сценарий бедствия** и после него
оператор может ответить на вопросы: что произошло, где он был виден, что
сделали, что в DLT, есть ли «висящие» компенсации — **без потери денег,
без дублей платежей и без блокировки остальных заказов**.

### Сценарий инцидента (что происходит по шагам)

| # | Шаг | Что происходит | Что должно быть видно |
|---|---|---|---|
| 1 | Большой поток | 300 заказов через REST order-service | все payment COMPLETED, `mq.consumer.lag=0` |
| 2 | payment-service медленный | платёжный шлюз отвечает 500 мс вместо ~50 (`/internal/simulator/slowdown?ms=500`) | `mq.consumer.lag` **наблюдаемо растёт**; backlog копится в Kafka, ничего не теряется |
| 3 | Падение инстанса B | kill инстанса payment-service (одна из реплик) | rebalance consumer group `payments-group` 2→1; инстанс A забирает партиции; заказы, созданные пока B мёртв, обрабатывает A |
| 4 | Рестарт B | инстанс B перезапущен | второй rebalance 1→2; in-flight сообщения доставляются **повторно** (at-least-once) |
| 5 | Повторные доставки | те же eventId повторно | лог `DUPLICATE OrderCreated ... skipping`; **ровно один** платёж/маркер/PaymentCompleted на заказ (идемпотентность по eventId + `unique(order_id)`) |
| 6 | Poison message | в `orders.events` запись с битым телом (`POST /internal/incident/poison` на order-service) | bounded retry исчерпан → запись в `orders.events.dlt` (reason `INVALID_JSON`); **остальные ключи/партиции не блокированы**; в DLT ровно одна запись |
| 7 | «Лечение» | `DELETE /internal/simulator/slowdown` на обоих инстансах | backlog сгорает: lag → 0, все «здоровые» заказы COMPLETED |
| 8 | Восстановление/итог | `GET /internal/recovery` (order/payment), DLT, метрики | `outbox.pending=0`, `saga.pending=0`, DLT=1 (poison), `lag=0`; post-mortem заполнен |

### Как воспроизвести (три способа)

**1) Операторский скрипт (Kafka-режим, два инстанса payment-service):**

```bash
# 0. брокеры
docker compose --profile postgres --profile kafka up -d

# 1. сам сценарий (порты 8080/8081/8082 должны быть свободны)
./scripts/incident.sh
# свой режим:
N=100 SLOW_MS=1000 STOP_WAVE=20 SLOW_WAVE=50 ./scripts/incident.sh
```

Скрипт сам запускает order-service + payment-service A/B, гоняет волны
заказов, замедляет шлюз, убивает/перезапускает инстанс B, шлёт poison и
печатает сводку (метрики, DLT, /internal/recovery).

**2) Вручную (сервисы уже запущены в Kafka-режиме, два инстанса на 8081/8082):**

```bash
# замедление шлюза (на обоих инстансах)
curl -X POST "http://localhost:8081/internal/simulator/slowdown?ms=500"
curl -X POST "http://localhost:8082/internal/simulator/slowdown?ms=500"
# поток заказов (любым числом)
curl -X POST http://localhost:8080/api/orders -H 'Content-Type: application/json' \
     -d '{"customerId":"c1","productId":"p1","amount":100,"quantity":1}'
# следить за lag (растёт):
curl -s http://localhost:8081/actuator/metrics/mq.consumer.lag
# падение инстанса B (kill процесса) -> заказы -> рестарт B -> lag сгорает
# poison:
curl -X POST http://localhost:8080/internal/incident/poison
# DLT (ключ + причина) и метрики DLT:
curl -s http://localhost:8081/internal/dlq/orders.events.dlt
curl -s http://localhost:8081/internal/dlq/metrics
# «лечение»:
curl -X DELETE http://localhost:8081/internal/simulator/slowdown
curl -X DELETE http://localhost:8082/internal/simulator/slowdown
# сводка:
curl -s http://localhost:8081/internal/recovery
curl -s http://localhost:8080/internal/recovery   # компоненты outbox + saga
```

**3) Тестами (Testcontainers, один запуск = полный инцидент):**

```bash
# 8 сценариев инцидента: поток, медленный consumer, падение+rebalance,
# повторные доставки, poison, падение Kafka, падение PostgreSQL + replay, метрики
mvn -pl payment-service -Dtest=FinalIncidentIntegrationTest test
# saga-метрики (initiated/completed с одинаковым reason)
mvn -pl order-service -Dtest=SagaIntegrationTest test
```

### Метрики, которые смотрит оператор (инцидент «виден»)

| Метрика (actuator/Prometheus) | Что значит | Ожидание в инциденте |
|---|---|---|
| `mq.consumer.lag` / `mq_consumer_lag` | отставание consumer'а (backlog) | 0 → пик N → 0 |
| `mq.consumer.process.time` | ср. время обработки | растёт при замедлении шлюза |
| `mq.consumer.active` | участников consumer group | 2 → 1 (падение B) → 2 |
| `mq.consumer.errors` / `mq.consumer.error.rate` | ошибки обработки | +1 на poison |
| `mq.dlq.events{dltTopic, reason}` | уходы в DLT по причинам | `INVALID_JSON` +1 (poison); `RETRY_EXHAUSTED` — при сбое БД |
| `mq.dlq.size{dltTopic}` | размер DLT | 1 (пока не разобран) |
| `mq.saga.compensations{phase, reason}` / `mq_saga_compensations_total` | saga-компенсации (запущены/завершены по причинам) | initiated−completed по reason = «висящие» (=0 после нормального сценария) |
| `mq.outbox.pending/failed` (order-service) | outbox | 0 |
| `payments COMPLETED` (БД, `SELECT count(*)`) | деньги | = числу «здоровых» заказов |

Grafana-дашборд (профиль `observability`, этап 9) — те же метрики графами.

### Логи, которые ищет оператор

| Строка (grep) | Значение |
|---|---|
| `DUPLICATE OrderCreated` / `idempotent skip` | повторная доставка погашена — дубля платежа нет |
| `POISON message` / `INVALID_JSON` | «яд» ушёл в DLT |
| `rebalance` (Kafka, INFO) | consumer вошёл/выпал из группы (падение/рестарт инстанса) |
| `Retries exhausted` / `sending ... to DLT` | bounded retry исчерпан, событие в DLT |
| `PaymentRefunded` / `OrderCancelled` | saga-компенсация идёт/завершена |
| `compensation INITIATED` / `compensation complete` (order-service) | фазы компенсации (связаны с метриками) |
| `replay` (DLT/outbox) | ручное восстановление |

### Как восстановить систему (краткий runbook)

1. **lag растёт**: проверить `mq.consumer.process.time` и `mq.consumer.errors`.
   - процесс.time высокий → шлюз/БД медленный: «вылечить» (снять slowdown,
     починить зависимость) — backlog сгорит сам (lag → 0).
   - errors растут → смотреть DLT: `GET /internal/dlq/{topic}`.
2. **инстанс упал**: перезапустить; дождаться rebalance (2 участника —
   `mq.consumer.active`); дождаться сгорания lag. Повторные доставки
   безопасны (идемпотентность).
3. **записи в DLT**: разбирать **точечно по eventIds**, не «всё сразу»:
   - `RETRY_EXHAUSTED` (transient, например БД была мертва): починить причину
     и `POST /internal/dlq/{topic}/replay {"eventIds":[...]}`;
   - `INVALID_JSON` (poison): replay не поможет (тело битое) — найти источник
     (кто публиковал) и исправить;
   - после replay: повторить не страшно — идемпотентность по eventId.
4. **«висящая» компенсация** (`/internal/recovery` → `saga.pending > 0`):
   проверить `payments.events.dlt` / `orders.events.dlt` (не дошёл
   PaymentRefunded?) и логи `PaymentRefunded`.
5. **Проверка ита**: `lag=0`, `outbox.pending=0`, DLT разобран, count
   COMPLETED = числу заказов, `unique(order_id)` — ни одного дубля.

### Что добавлено на этапе 10 (файлы)

| Файл | Назначение |
|---|---|
| `common/.../metrics/SagaMetrics.java` | counter `mq.saga.compensations{service, phase=initiated\|completed, reason}` + сводки (initiated/completed/pending по причинам) |
| `common/.../recovery/RecoveryController.java` | `GET /internal/recovery` (общий): uptime + размеры DLT + компоненты-провайдеры |
| `order-service/.../recovery/SagaRecoveryStatus.java` | компонент `saga` в `/internal/recovery` (initiated/completed/pending) |
| `order-service/.../api/IncidentSimulatorController.java` | `POST /internal/incident/poison` (поисковое сообщение в `orders.events`) |
| `order-service/.../db/migration/order/V7__saga_compensation_reason.sql` | колонка `processed_saga_events.reason` — причина компенсации для метрик |
| `order-service/.../domain/ProcessedSagaEvent.java` | маркер saga-события с причиной |
| `payment-service/.../api/FinalIncidentIntegrationTest.java` | E2E: 8 сценариев полного инцидента (два инстанса, Kafka + PG) |
| `order-service/.../api/SagaIntegrationTest.java` (+тест) | E2E: метрики компенсации initiated/completed с одинаковым reason |
| `order-service/.../service/OrderServiceTest.java` (+тест) | unit: метрики компенсации несут один reason в обеих фазах |
| `scripts/incident.sh` | операторский сценарий инцидента (воспроизведение без тестов) |
| `docs/POSTMORTEM-template.md` | шаблон post-mortem (blameless) |
| `docs/POSTMORTEM-stage10.md` | заполненный post-mortem учебного инцидента |

### Тесты этапа 10 (список)

`FinalIncidentIntegrationTest` (payment-service, Testcontainers Kafka+PG,
два экземпляра в одной consumer group):

1. `largeTraffic_noEventLoss` — большой поток: 120 заказов, все COMPLETED, lag=0, DLT чист;
2. `slowConsumer_lagGrows_noLoss` — медленный consumer: lag наблюдаемо растёт, backlog в Kafka; после «лечения» — все 30 обработаны, lag=0, DLT чист;
3. `instanceCrash_rebalance_noEventLoss` — инстанс B падает (rebalance 2→1), заказы обрабатывает A; рестарт B (rebalance 1→2); на все 20 заказов — ровно по 1 платежу/маркеру/PaymentCompleted;
4. `redelivery_noDuplicates` — повторная доставка (3 раза одно событие): ровно 1 платёж/маркер/PaymentCompleted; след в логах `DUPLICATE OrderCreated`;
5. `poisonMessage_dlqAndNoBlocking` — poison (не-JSON) в DLT (`INVALID_JSON`); заказ в той же партиции ПОСЛЕ яда обработан; в DLT ровно 1 запись;
6. `kafkaFailure_noLossNoDuplicates` — падение брокера: после рестарта новые заказы доставлены, старые не переработаны (ни потерь, ни дублей);
7. `postgresFailure_eventsToDlt_thenReplay` — падение БД: события в DLT (`RETRY_EXHAUSTED`); точечный replay по eventIds — ровно один раз; повторный replay — no-op;
8. `metricsReflectIncident_andSystemRecovers` — пик lag>0, `mq.dlq.events` и `mq.consumer.errors` выросли, lag виден в `/actuator/metrics`; после — lag=0, группа 2 участника, `/internal/recovery` жив.

Связанные: `SagaIntegrationTest.sagaCompensation_metrics_initiatedAndCompletedShareReason` (E2E),
`OrderServiceTest.sagaCompensation_metrics_carrySameReasonInBothPhases` (unit),
`SagaMetricsTest` (common, unit), `RecoveryIntegrationTest`, `ObservabilityIntegrationTest` (этапы 8F/9).

### Критерии завершения этапа 10

- [x] Большой поток: система справляется — все заказы COMPLETED, lag=0;
- [x] Медленный payment-service: lag **наблюдаемо растёт** (метрика), сообщения копятся в Kafka и не теряются; после «лечения» backlog сгорает;
- [x] Падение инстанса: rebalance consumer group, оставшийся забирает партиции; заказы, созданные во время простоя, не теряются; после рестарта — повторные доставки **без дублей** (ровно один платёж);
- [x] Poison message: уходит в DLT (reason `INVALID_JSON`), остальные сообщения (в т.ч. в той же партиции после яда) обрабатываются — поток не заблокирован;
- [x] Деньги не теряются (count COMPLETED = числу «здоровых» заказов), дублей платежей нет (`unique(order_id)`), идемпотентность по eventId;
- [x] Метрики отражают инцидент: lag, process.time, errors, dlq.events, consumer.active, saga.compensations; `GET /internal/recovery` (outbox + saga);
- [x] Воспроизводимость: `./scripts/incident.sh` + `FinalIncidentIntegrationTest` + post-mortem (шаблон и заполненный пример);
- [x] Unit-тесты зелёны без Docker (E2E пропускаются без Docker-демона).

---

**Этап 10 завершён.** Проект объединяет RabbitMQ и Kafka, надёжность
(ack/retry/DLQ/outbox), идемпотентность, saga с компенсациями, наблюдаемость
(метрики/логи/Prometheus+Grafana) и полный учебный инцидент с runbook и post-mortem.

## Этап 11: финализация — аудит, доработка, финальная проверка

Финальная проходка всего проекта по блокам: код, тесты, документация,
Docker Compose, полная проверка.

### Что сделано

**Код (аудит + доработка):**
- Проверены все 5 сервисов и модуль `common`: единый паттерн обработчиков
  ошибок (Rabbit: manual ack + retry-очередь + DLX; Kafka: общий
  `KafkaConsumerPipeline` с bounded retry + DLT), единая иерархия ошибок,
  идемпотентность в каждом consumer'е (маркер eventId в одной транзакции
  с бизнес-операцией).
- Найдена и исправлена ошибка `DlqMetrics`: `recordReplayMessage(topic)`
  инкрементировал тегированный счётчик, а `replayMessages()` читал
  не-тегированный — в `GET /internal/dlq/metrics` «replayed» всегда был 0.
- Приведены к единому стилю `application.yml` всех сервисов: datasource через
  переменные окружения (`POSTGRES_HOST/PORT/DB/USER/PASSWORD` с дефолтами),
  `hikari.maximum-pool-size`, `management.endpoint.health.show-details: always`,
  единый logging-уровень `com.example.mq: INFO`. Исправлена тонкость
  inventory-service: `management`/`logging` стояли внутри YAML-документа
  профиля `kafka` и не действовали в RabbitMQ-режиме (актуаторы
  metrics/prometheus не экспонировались).
- Заглушки/TODO/FIXME/мёртвый код: отсутствуют.

**Тесты:** добавлены пропуски покрытия — `DlqMetricsTest` (5, common: DLQ/
processed/replay/dropped/error-rate) и `OrderCreatedListenerTest` (4, inventory:
Rabbit-consumer — успех, poison, сбой сервиса поглощается, correlationId в MDC).
Итог: **356 тестов** (279 unit + 77 интеграционных) — полный список в разделе
«Список тестов (финальный, этап 11)».

**Документация:** актуализированы «Структура репозитория» и «Список тестов»;
разделы этапов 1–10 не менялись; добавлены `docs/POSTMORTEM-template.md`,
`docs/POSTMORTEM-stage10.md`, `docs/RUNBOOK-8F.md`, `docs/stage9-flow.mmd`;
`scripts/load-test.sh` (8E) и `scripts/incident.sh` (10).

**Docker Compose:** профили `postgres`, `rabbitmq`, `kafka` (KRaft),
`observability` (Prometheus+Grafana) — healthy-чеки, volume'ы, переменные
окружения; сервисы читают подключения через env (дефолты — localhost).

### Команды (финальная проверка)

```bash
# полная сборка + все тесты (E2E требуют Docker; без него пропускаются)
mvn verify

# только unit-тесты (без Docker)
mvn test

# отдельный модуль / отдельный класс
mvn -pl payment-service test
mvn -pl payment-service -Dtest=FinalIncidentIntegrationTest test

# запуск (RabbitMQ-режим, дефолт)
docker compose --profile postgres --profile rabbitmq up -d
mvn -pl order-service spring-boot:run
mvn -pl payment-service spring-boot:run
mvn -pl inventory-service spring-boot:run
mvn -pl notification-service spring-boot:run
mvn -pl audit-service spring-boot:run

# запуск (Kafka-режим, этапы 5–10)
docker compose --profile postgres --profile kafka up -d
mvn -pl order-service spring-boot:run -Dspring-boot.run.profiles=kafka
mvn -pl payment-service spring-boot:run -Dspring-boot.run.profiles=kafka
mvn -pl inventory-service spring-boot:run -Dspring-boot.run.profiles=kafka

# наблюдаемость (этап 9)
docker compose --profile observability up -d   # Prometheus :9090, Grafana :3000

# инцидент (этап 10)
./scripts/incident.sh
```

### Итоговая архитектура (Kafka-режим, этапы 7–10)

```
                         POST /api/orders (201 CREATED сразу)
                                │
                                ▼
┌──────────────────────────── order-service :8080 ────────────────────────────┐
│ OrderService: заказ + (Kafka-режим) событие в таблицу OUTBOX — 1 транзакция │
│ OutboxRelay: poll → publish с ack → PROCESSED / retry+backoff / FAILED      │
│ OutboxReplayer: replay FAILED (8F)      GET /internal/recovery (8F/10)      │
│ Kafka-консумеры (через KafkaConsumerPipeline):                              │
│   payments.events → PaymentCompleted (идемпотентно, PAID)                   │
│   inventory.events → InventoryReserved (CONFIRMED) / InventoryFailed        │
│                → SAGA-компенсация: refund + OrderCancelled (8, 10)          │
└──────┬──────────────────────────────────────────▲────────────────────────────┘
       │ orders.events (key=orderId, 3 партиции)  │
       ▼                                          │
┌─── Apache Kafka (KRaft) ─────────────────────────┴────────────────────────────┐
│ orders.events / payments.events / inventory.events   +   *.dlt (8C)           │
└──┬───────────────────────────────▲─────────────────────────┬──────────────────┘
   │ (group payments-group, 2 инстанса) │ payments.events   │ (group inventory-group)
   ▼                                   │                    ▼
┌─ payment-service :8081/:8082 (2 инстанса) ─────┐   ┌─ inventory-service :8082 (kafka) ─┐
│ OrderCreated → Payment PENDING→COMPLETED  │   │ PaymentCompleted → reserve        │
│ маркер eventId + unique(order_id) (6)     │   │ маркер eventId + уникальность      │
│ refund по PaymentRefunded (8)             │   │ (InventoryReserved/InventoryFailed)│
│ симулятор: fail-all/decline-all/slowdown  │   └──────────────────────────────────────┘
└──────────────────────────────────────────┘
RabbitMQ-режим (дефолт, этапы 2–4): тот же платёжный путь через exchange/очереди
(publisher confirms, manual ack, retry/DLQ), + доменная шина: topic exchange
orders.exchange → payment/inventory/notification, fanout → audit-service.
```

### Изученные концепты (полный список)

**RabbitMQ:** exchanges (direct/topic/fanout), routing key/binding, очереди,
manual ack (ack/nack/requeue), publisher confirms, retry с exponential backoff
через retry-очереди + TTL, DLX/DLQ (`x-retry-count`, `x-death`), prefetch/
concurrency (backpressure, basic.qos), durable-сущности, Management UI.

**Kafka:** топика/партиции, key → партиционирование, consumer groups и
rebalance, manual offsets (commitAfter/commitAsync, offset в обработчике),
semantics at-least-once и почему exactly-once «по бизнесу», DLT-топики +
bounded retry, max.poll.records/fetch-настройки (backpressure), consumer lag.

**Надёжность и паттерны:** идемпотентность (маркер eventId + бизнес-маркер
+ DB-unique — три уровня), transactional outbox (relay + replay FAILED),
saga (choreography, компенсации: InventoryFailed → refund → OrderCancelled),
идемпотентные компенсации, poison messages (INVALID_JSON/NON_RETRYABLE/
UNKNOWN_EVENT_TYPE), целевой replay DLT по eventIds, head-of-line блокировка
и защита от неё (drop после N неудач DLT), версионирование событий (envelope),
корреляция и recovery-эндпоинт (`/internal/recovery`).

**Наблюдаемость:** Micrometer (counters/timers/gauges: mq.consumer.*,
mq.dlq.*, mq.outbox.*, mq.saga.*, mq.recovery.*), correlationId
(HTTP → AMQP → Kafka → MDC-логи), Prometheus + Grafana, lag/queue depth
сampler'ы, post-mortem и runbook как артефакты.

**Инструменты:** Testcontainers (PostgreSQL/RabbitMQ/Kafka в тестах),
Flyway (схема только из миграций), JUnit 5 + Mockito + Awaitility,
Docker Compose profile'ы, нагрузочное тестирование (load-test.sh, incident.sh).

### Критерии завершения проекта

- [x] Все этапы 0–10 завершены, git-теги `stage-N`, каждый независимо запускаем;
- [x] Код: единые паттерны обработчиков ошибок и идемпотентности во всех
      сервисах; заглушек/TODO/FIXME нет; конфигурации выровнены;
- [x] Тесты: 356 (279 unit + 77 интеграционных), `mvn verify` зелёный
      (с Docker — все E2E; без Docker — unit зелёные, E2E skipped);
- [x] Документация: README (этапы 1–11, команды, метрики, критерии),
      post-mortem (шаблон + пример), runbook 8F, схема 9;
- [x] Docker Compose: 4 профиля (postgres/rabbitmq/kafka/observability),
      сервисы запускаются одним набором команд;
- [x] Финальная проверка: полная сборка всех модулей, воспроизводимость
      инцидента (скрипт + тест), система не теряет деньги, не дублирует
      платежи и не блокирует поток при сбоях.

## Этап 12: управление контрактами событий — JSON Schema, Schema Registry, эволюция схем

Этап 8D ввёл версионирование событий «вручную»: `eventVersion` в конверте +
`EventContracts` (диапазон `[oldest, current]` на consumer'е). Этап 12
добавляет то, что в production-системах делает **Confluent Schema Registry**:
контракт каждого payload'а — формальная JSON Schema, проверяется **на
producer'е (reject)** и **на consumer'е (DLT)**, а совместимость новых версий
со старыми — проверяется алгоритмически.

### Что сделано

**Код:**
- Новый пакет `com.example.mq.common.contract` (модуль `common`):
  - `EventSchemaRegistry` — локальный аналог Confluent Schema Registry:
    хранилище JSON Schema (draft-07) на пары `eventType+version`,
    `validatePayload(...)` (валидация через networknt json-schema-validator),
    `checkBackwardCompatible(...)` (алгоритмическая проверка обратной
    совместимости новой версии со старой), `registerSchema(...)` (реестр
    расширяется в рантайме — как REST-вызов в настоящий Schema Registry);
  - `CompatibilityReport` / `CompatibilityChange` — результат проверки:
    список нарушений (смена типа, удаление обязательного поля, сужение
    enum'а, …) или OK;
  - `IncompatibleSchemaException` — нарушение контракта на producer'е.
- Схемы — ресурсы `common/src/main/resources/contract/schemas/`:
  `OrderCreated-v1…v4.json`, `InventoryFailed-v1…v3.json` (draft-07).
- **Producer:** `EventEnvelopeCodec` (конструктор c registry) валидирует
  payload по схеме объявленной версии **до публикации**; нарушение —
  `IncompatibleSchemaException`, событие в брокер не уходит (ошибка —
  «как можно раньше», у источника).
- **Consumer:** `KafkaConsumerPipeline` (конструктор c registry) валидирует
  payload **после** разбора конверта и проверки версии, **до** бизнес-
  обработки; нарушение — DLT с причиной `SCHEMA_VIOLATION` (в заголовках
  DLT — полный список нарушений), ack, поток не блокируется.
  Типичные причины в DLT: отсутствующее обязательное поле, значение enum
  вне словаря, (в будущем) изменённый тип.
- Эволюция контрактов (backward-совместимые шаги, каждый — новая версия):
  - `OrderCreated` v3 → **v4**: + опциональное `discountCode`
    («добавили опциональное поле»);
  - `InventoryFailed` v1 (legacy, free-form `reason`) → **v2**
    (+ опциональное `failureCode`, enum `[OUT_OF_STOCK]`) → **v3**
    (+ новое значение enum `BACKORDER` — «добавили новое значение enum»);
    свободный текст `reason` сохраняется для человека, `failureCode` —
    машина-читаемый словарь;
  - `EventContracts`: OrderCreated `current=4`, InventoryFailed
    `current=3` (диапазоны `[1,4]` / `[1,3]` — старые версии по-прежнему
    читаются).
- `InventorySimulator`: детерминированный `failureCode(orderId)`
  (OUT_OF_STOCK / BACKORDER), `SimulatorController`:
  `POST /internal/simulator/inventory/out-of-stock/{orderId}` и
  `?code=BACKORDER` (неизвестный код — 400).

**Тесты (контрактные):**
- `EventSchemaRegistryTest` (18) — `common`: загрузка реестра, валидные/
  невалидные payload'ы, backward-совместимость (опциональное поле — OK;
  смена типа / удаление обязательного / сужение enum'а — reject),
  неизвестная версия — валидация пропускается (её ловит диапазон
  `EventContracts`).
- `EventEnvelopeCodecTest` (+4) — producer: текущая версия валидна;
  отсутствие обязательного поля — `IncompatibleSchemaException`;
  значение enum вне словаря — reject; старый producer (v3 без нового
  поля) публикуется успешно (backward-совместимость).
- `KafkaConsumerPipelineTest` (+8) — consumer: v4 обрабатывается;
  предыдущие версии v1/v2 читаются; смена типа поля — DLT; отсутствие
  обязательного поля — DLT; новое значение enum `BACKORDER`
  обрабатывается; значение enum вне словаря — DLT; legacy-`null` в
  опциональном поле — обрабатывается.
- `InventoryServiceTest` (+1) — сервис: симулятор `BACKORDER` →
  `InventoryFailed` с `failureCode=BACKORDER` и текущей версией.

Итого модуля `common`: 152 теста, все модули — `mvn test` зелёный.

### Как работает эволюция схем (механика)

```
producer                                   consumer
  │                                          │
  │ 1. payload + eventVersion                │
  │ 2. EventSchemaRegistry.validatePayload() │  ← нарушение: IncompatibleSchemaException
  │    (схема <Type>-v<N>.json)              │    (событие НЕ публикуется)
  │ 3. EventEnvelopeCodec.encode() ──topic──▶│
  │                                          │ 4. разбор конверта, EventContracts:
  │                                          │    версия вне [oldest,current] → DLT
  │                                          │    (UNSUPPORTED_EVENT_VERSION)
  │                                          │ 5. EventSchemaRegistry.validatePayload()
  │                                          │    ← нарушение: DLT (SCHEMA_VIOLATION), ack
  │                                          │ 6. бизнес-обработка
```

- **Версия — часть адреса контракта.** `(eventType, eventVersion)` uniquely
  выбирает схему. Конверт уже несёт `eventVersion` (этап 8D), поэтому
  «кто и когда опубликовал» не теряется даже при replay с DLT/offsets.
- **Три зоны ответственности:** диапазон версий (`EventContracts`) —
  «понимаю ли я эту версию вообще»; JSON Schema — «верен ли payload этой
  версии»; бизнес-валидация — «разрешает ли это бизнес» (этап 8C).
- **Несовместимое изменение ловится трижды:** `checkBackwardCompatible`
  (dev-time, до релиза), producer (reject), consumer (DLT). Ни одна из
  точек не обязательна сама по себе — вместе они дают «не сломать чужих».

### Backward-совместимость: что можно, что нельзя

**Можно (consumer прежних версий продолжает работать):**

| Изменение | Пример в проекте | Почему безопасно |
|---|---|---|
| Новое **опциональное** поле | OrderCreated v4: `discountCode` | Старый consumer не видит поле — отсутствие = «не задано»; новый consumer обязан обрабатывать и отсутствие |
| Новое **значение enum** (consumer читает как String) | InventoryFailed v3: `BACKORDER` | Старый consumer прочитает строку и обработает генерично (правило проекта: нет строгого `switch` по словарю); JSON Schema старой версии такое значение отклонит — значит, событие v3 нельзя публиковать со схемой v2 |
| Новый **eventType** | OrderConfirmed (8D) | Старые consumer'ы для него — UNKNOWN_EVENT_TYPE (свой DLQ у конкретного consumer'а; типно-агностичные notification/audit просто копируют) |
| Подъём `eventVersion` | любой шаг выше | версия в конверте; диапазон consumer'а `[oldest, current]` |

**Нельзя (breaking — только новый eventType или «новый мажор», который
старые consumer'ы не поймут):**

| Изменение | Почему ломает |
|---|---|
| Смена **типа** поля (`amount`: string → number) | Старый consumer упадёт при deserialization (SCHEMA_VIOLATION в DLT вместо работы); JSON Schema старой версии такое событие отклонит |
| **Удаление/переименование** обязательного поля | Старый consumer не найдёт поле → ошибка |
| Опциональное → **обязательное** | Старые producer'ы не заполняют новое обязательное поле → валидация падает у них, а consumer'у приходят «дырявые» события |
| **Сужение** словаря (убрать значение enum) | Старые события со старым значением больше не валидны по новой схеме — история в топике/DLT «внезапно» стала невалидной |

`checkBackwardCompatible(oldVersion, newVersion)` проверяет именно эти
правила и возвращает `CompatibilityReport` с перечнем нарушений.

### JSON Schema против Avro

| Критерий | JSON Schema (этот проект) | Avro |
|---|---|---|
| Формат данных | JSON (человекочитаемый, любой парсер) | бинарный (компактный, быстрый) |
| Связь «схема ↔ данные» | **слабая**: схема описывает JSON, но JSON самодостаточен (поля именованы в данных) | **сильная**: бинарные данные без схемы нечитаемы |
| Evolving | хорошо: добавление полей/значений — тривиально | хорошо: добавление полей с default — тривиально, но требует соблюдения порядка/UID |
| Tooling в Java | валидаторы (networknt и др.) — проверять можно где угодно, даже в скриптах | `avro`-мaven-кодген — типы на producer'е и consumer'е, compile-time безопасность |
| Schema Registry | нужен, если схемы в файлах/отдельном хранилище | **практически обязателен** (данные без схемы бессмысленны; Confluent SR — стандарт де-факто) |
| Когда выбирать | учебные/демо-системы, mixed-стек (JS/Python/Java), JSON уже на проводе | высокие volumes, строгие SLA, «контракт на уровне типа», миграция с бинарных форматов |

Выбор проекта — **JSON Schema**: payload'ы уже JSON (этап 8D), схемы читаются
и проверяются без кодогенерации, а механика registry/compatibility —
та же, что в Confluent SR. Переход на Avro не потребовал бы менять
архитектуру (registry/валидация — та же точка), только сериализацию.

### Зачем нужен Schema Registry (и когда он избыточен)

**Нужен, когда:**
- событий много и consumer'ов много — руками сверять «producer'ы и
  consumer'ы понимают друг друга» невозможно;
- версии живут **долго** (Kafka — недели/месяцы данных в топике, DLT,
  replay с offset'ов): новый consumer обязан читать старые версии, старые
  consumer'ы — новые события;
- есть **несколько команд** — контракт должен проверяться машинально
  (CI: `checkBackwardCompatible` как gate), а не «в переписке»;
- данные бинарные (Avro/Protobuf) — без реестра схем прочитать запись
  невозможно.

**Избыточен (или упрощается), когда:**
- событий один-два, consumer'ы в одном репозитории — достаточно
  `EventContracts` + unit-тесты (этап 8D);
- payload'ы маленькие JSON и «контракт» — это record-класс в `common`
  (compile-time) — registry лишь добавляет runtime-проверку;
- протокол JSON и все стороны в одном CI — схемы можно держать в
  репозитории как ресурсы (как здесь: `contract/schemas/`) — локальный
  `EventSchemaRegistry` — это и есть упрощённый Schema Registry.

### Почему смена типа поля опасна (подробнее)

1. **at-least-once + старые данные в топике.** После деплоя «нового
   producer'а» в топике ещё лежат события **старой** схемы (и, наоборот,
   при откате — новые). Consumer'у всё равно, «кто виноват»: ему пришли
   данные, которые его схема/класс не понимает. Смена типа превращает
   «половину дня» в «половину дня DLQ» (SCHEMA_VIOLATION).
2. **Replay не спасает.** DLT/offsets хранят байты **с той же** версией
   в конверте; «починить» тип постфактум можно только миграцией данных —
   а это уже отдельный проект.
3. **Разные времена деплоя.** 8F показал: инстансы consumer'ов живут
   параллельно (rebalance, rolling update). Смена типа требует, чтобы все
   consumer'ы обновлялись **атомарно** — в choreography'и это не
   гарантируется (в отличие от addition optional field, где любой subset
   работает).
4. **Идемпотентность не защищает от мусора.** Маркер eventId гарантирует
   «обработали один раз», но не «обработали правильно»: событие со
   сломанным типом будет в DLT, а бизнес-операция (заказ, платёж) —
   «зависшая» до ручного replay.
5. **Стоимость ошибки асимметрична.** Добавить опциональное поле —
   «бесплатно» (все старые варианты продолжают работать). Сменить тип —
   каждый consumer, не обновлёный вовремя, получает поток DLQ-записей:
   мониторинг, triage, миграция, replay — как инцидент этапа 10, только
   по вашей вине.

Правило проекта (неизменно с 8D): **эволюция — только addition**
(опциональные поля, значения enum, новые типы); смена типа/удаление —
только новый eventType (новый «мажорный контракт»), старые consumer'ы
просто его не подписывают.

### Как проверить

```bash
# контрактные тесты (registry/compatibility/producer/consumer)
mvn -pl common test
# или все
mvn test

# вручную (Docker, профиль kafka):
# 1. симулятор — новое значение enum:
curl -X POST "http://localhost:8082/internal/simulator/inventory/out-of-stock/$(cat /proc/sys/kernel/random/uuid)?code=BACKORDER"
#    → InventoryFailed v3 с failureCode=BACKORDER (валидно по схеме v3)
# 2. consumer'ы читают и старые (v1), и новые (v3) версии (диапазон [1,3]);
# 3. невалидный payload (убрать обязательное поле / чужое значение enum)
#    → DLT inventory.events.dlt, причина SCHEMA_VIOLATION (список нарушений
#    в заголовках), ack — поток не блокируется;
# 4. producer с изменённым типом поля → IncompatibleSchemaException ДО
#    публикации (в лог сервиса, в брокер событие не уходит).
```

## Этап 13: exactly-once semantics и идемпотентный producer

Этап 7 дал нам **outbox + at-least-once доставку**: событие не теряется,
но дубли возможны (окно «Kafka commit успешен, но пометка PROCESSED ещё
не закоммичена»), а дубли гасит **бизнес-идемпотентность consumer'а по
`eventId`** (этап 6). Этап 13 поднимает уровень гарантий по вертикали —
от producer'а до транзакционной видимости — и отдельно показывает,
**где именно** каждая гарантия заканчивается:

```
producer:  retry ──> idempotent producer ──> transactional producer
broker:    дедупликация (pid,seq) ──> атомарный commit группы записей
consumer:  read_uncommitted ──> read_committed (+ business idempotency)
```

### 13.1 Delivery semantics: четыре уровня (что гарантирует каждый)

| Уровень | Что может случиться | Где достигается |
|---|---|---|
| **at-most-once** | запись может **потеряться** (сбой между commit'ом и обработкой); дублей нет | `auto.commit` + commit **до** обработки / `isolation.level=read_uncommitted` + «commit в лоб» |
| **at-least-once** | запись **не теряется**, но может прийти **повторно** | commit **после** обработки (ручной `commitSync`), retry'ы, outbox (этап 7) |
| **effectively-once** | доставка — at-least-once, но **бизнес-эффект ровно один** | at-least-once + **идемпотентная обработка** (маркер `eventId`, этап 6) |
| **exactly-once (EOS)** | атомарность **внутри закрытого контура**: input → transform → output (Kafka Streams), «всё или ничего» | transactional producer + `read_committed` + Streams EOS v2 |

Ключевое различие, которое обычно путают:
* **at-least-once vs at-most-once** — про **потери против дублей**
  (позицию offset-а относительно бизнес-операции);
* **effectively-once** — про **бизнес-эффект**: дубль доставки допустим,
  дубль эффекта — нет;
* **exactly-once (Kafka EOS v2)** — не «каждое сообщение обработано
  ровно один раз вообще во Вселенной», а **транзакционная атомарность
  между темами**: либо все записи транзакции видимы (для
  `read_committed`), либо ни одной. Сбой внутри — abort всей транзакции,
  consumer'ы ничего не видели и не обрабатывали.

### 13.2 Producer: retry и idempotent producer

**Проблема обычного retry.** Producer отправил запись, но **не получил
подтверждения** (таймаут, сбой leader'а, сеть). Повторяет отправку.
Брокер на самом деле записал оригинал → **дубль в топике** — даже при
`acks=all`. Сбой «между публикацией и подтверждением» — самый классический
источник дублей.

**Idempotent producer** (`enable.idempotence=true`, включён в проекте по
умолчанию — `app.mq.producer.*` в `MqProperties.Producer`):
* producer получает у брокера **`producerId` (PID)**;
* для каждой партиции ведётся **последовательный счётчик (sequence)**;
* брокер дедуплицирует повторные записи с `(PID, partition, sequence)`,
  уже встреченной ранее: повторная отправка того же события **не создаёт
  дубля**;
* работает **в связке с `acks=all` и ordering** — idempotent producer
  не повторяет запись, пока не завершена предыдущая (порядок в пределах
  партиции сохраняется).

Ограничение: дедупликация действует, пока **жив тот же PID**
(по умолчанию до 7 дней, `transactional.id.timeout.ms`). Рестарт
producer'а без `transactional.id` — новый PID — дедупликация по нему
не действует. Отсюда следующий уровень.

### 13.3 Transactional producer + transactional outbox

**Transactional producer** — idempotent producer + **транзакции**:
* `beginTransaction()` → серия `send()` → `commitTransaction()`:
  все записи видны consumer'ам **атомарно** (коммит одной группы);
* `abortTransaction()` — **ни одна** запись группы не становится
  видимой `read_committed` consumer'ам;
* `transactional.id` (у нас `order-outbox-<pid>` через
  `setTransactionIdPrefix`) — **стабильный PID**: после рестарта
  producer'а транзакции того же `transactional.id` «додёргиваются»
  (fencing старых PID, continuation после рестарта);
* **в одну транзакцию** можно включить и **commit offset'ов consumer'а**
  (`sendOffsetsToTransaction`) — основа EOS в Streams.

**Transaction outbox в этом проекте** (`app.outbox.transactional=true`):
relay из этапа 7 публикует события уже **по транзакциям на уровне
агрегата**:
* события **одного `aggregateId`** (например, `OrderCreated` +
  `OrderCancelled` одного заказа) отправляются **одной Kafka-транзакцией**
  и закоммичиваются одним commit'ом;
* события **разных агрегатов** — в разных транзакциях (один зависший
  агрегат не держит чужие события);
* сбой внутри транзакции (учебный fault point `mid-transaction` в
  `OutboxFaultSimulator`) — **abort всей группы**: ни одно событие
  агрегата не видно, relay повторяет **всю группу** целиком (все или
  ноль — атомарность);
* **важно**: transactional outbox **не делает доставку exactly-once**.
  Окно «Kafka commit успешен, но `markProcessed` ещё не закоммичен»
  остаётся (это уже DB-транзакция другого ресурса) — повторная
  публикация группы при рестарте возможна, и дубли, как и в этапе 7,
  гасит **бизнес-идемпотентность consumer'а**. Transactional outbox
  добавляет **атомарность видимости** (все события агрегата или ни
  одного), а не «ровно одну доставку».

### 13.4 Consumer: `read_committed` vs `read_uncommitted`

`isolation.level` (в проекте — `app.mq.consumer.kafka.isolation-level`,
по умолчанию `read_uncommitted`):
* **`read_uncommitted`** (default): consumer видит **все** записи,
  включая те, что уже записаны, но **ещё не закоммичены**
  (transaciton в процессе). Если транзакция abort'нется — consumer уже
  мог увидеть и обработать эти записи!
* **`read_committed`**: consumer видит только **закоммиченные**
  транзакции и **не-транзакционные** записи; aborted-записи
  проматываются и **никогда не читаются**.

Для transactional outbox consumer'ы **обязаны** работать на
`read_committed`: только тогда abort группы (сбой `mid-transaction`)
останется для них невидимым. В integration-тесте
(`TransactionalOutboxIntegrationTest`, требует Docker) показано на
реальном payment-service: после abort **ни одно** событие агрегата не
видно; после retry группы — ровно по одному.

### 13.5 Почему exactly-once НЕ отменяет бизнес-идемпотентность

Типичная ошибка: «включил EOS — можно убирать маркеры eventId из
consumer'ов». Нельзя. Причины:

1. **EOS — не «одна доставка», а атомарность контура.** Kafka EOS
   гарантирует: *если* событие было закоммичено *внутри транзакции
   контура input→output — consumer увидит его ровно один раз. Но
   «обработал бизнес-эффект ровно один раз» — это другое утверждение.
2. **Границы EOS.** EOS покрывает **только путь Kafka→Kafka внутри
   Streams-приложения** (input topics → topology → output topics).
   Наш payment-service — **внешний** consumer'ы: DB-запись, вызов
   платёжного шлюза, отправка уведомления. Сбой **между** commit'ом
   бизнес-транзакции и `sendOffsetsToTransaction` (окно crash'а)
   EOS не закрывает: после восстановленияStreams **перечитает** эти
   записи (abort task-транзакции), и **бизнес-эффект уже был** —
   без маркера eventId это **второй платёж**.
3. **Контур не обязателен к закрыванию.** Если какой-то consumer
   (например, notification-service) **не входит** в транзакционный
   контур (обычный `@KafkaListener`), ему доставка at-least-once, и
   только его **собственная** идемпотентность защищает от дублей.
4. **Рестарты и rebalance.** Даже в идеальном EOS-конуре: task
   abort → восстановление с последнего commit'а → **повторная
   переработка** записей. Трансформация в топологии идемпотентна
   (чистая функция), но **side-effect'ы** (вызов API, запись в БД) —
   нет.
5. **Два ресурса.** Бизнес-операция (PostgreSQL) и commit offset
   (Kafka) — **два разных ресурса**: двухфазный commit между ними
   невозможен/нецелесообразен. Оставшееся окно закрывается
   идемпотентностью: повторный эффект «погашается» маркером
   (`payment.event_id UNIQUE`, `processed_events.event_id UNIQUE`).

Вывод (неизменное правило проекта, продолжение этапов 6/8):
**delivery-гарантии уменьшают ЧАСТОТУ дублей, но не отменяют
идемпотентность обработки**. Маркер `eventId` — последний рубеж, он
остаётся в каждом consumer'е независимо от того, включён ли EOS.


### 13.6 Лабория `exactly-once-lab`: crash-сценарии на реальном Kafka

Отдельный учебный модуль `exactly-once-lab` (запускается standalone:
`docker compose --profile kafka up kafka` + `mvn -pl exactly-once-lab
spring-boot:run`) прогоняет **один и тот же сценарий** — 60 записей,
«краш» после 40-й, «рестарт» consumer'а — на четырёх режимах.
Результат (в логах `LabRunner`, детерминирован):

| Режим | Что делает consumer | lost | дубли | бизнес-эффекты |
|---|---|---|---|---|
| **AT_MOST_ONCE** | commit **до** обработки | **1** (40-я запись) | 0 | 59 |
| **AT_LEAST_ONCE** | обработка **до** commit'а | 0 | 1 | **61** (дубль обработан повторно!) |
| **EFFECTIVELY_ONCE** | обработка до commit'а + маркер eventId | 0 | 1 | **60** (дубль погашен) |
| **EOS (Kafka Streams)** | «краш» в processor'е → **abort task-транзакции** → восстановление с последнего commit'а | 0 | 0 | ровно **60** уникальных записей в output (`read_committed`); часть записей **переработана заново** (abort → retry) |

Ключевые наблюдения:
* **at-least-once без идемпотентности = 61 эффект на 60 событий** —
  именно то, что защищает маркер eventId в реальных consumer'ах;
* **effectively-once — это at-least-once + идемпотентность**, а не
  отдельная «магия брокера»;
* **EOS в Streams**: «краш» внутри обработки abort'ит транзакцию — в
  output (читается `read_committed`) появляются **ровно 60 уникальных**
  записей, ни потерь, ни дублей; счётчик обработанных **входами**
  больше 60 — абортнутый хвост **переработан заново**. «Ровно один раз»
  достигается не «без повторов», а «повтор + атомарный abort хвоста».

### 13.7 Что изменилось в сервисной части

* `common` — `MqProperties.Producer` (`idempotent=true`, `retries=100`,
  `delivery.timeout.ms=10s`) и
  `MqProperties.Consumer.Kafka.isolationLevel` (default
  `read_uncommitted`, для transactional outbox — `read_committed`);
* **order-service**:
  * `KafkaConfig` — idempotent producer (acks=all +
    `enable.idempotence`), `DefaultKafkaProducerFactory` с
    `transactionIdPrefix=order-outbox-` (transaction-capable),
    `KafkaTransactionManager` + Spring `TransactionTemplate`
    (`kafkaTransactionTemplate`, timeout из
    `app.outbox.transaction-timeout`);
  * `OutboxRelay` — режим `app.outbox.transactional=true`: батч
    группируется по `aggregateId`, каждая группа — **одна Kafka-
    транзакция**; unreadable payload помечается `FAILED` до начала
    транзакции; сбой внутри — retry всей группы;
  * `OutboxFaultSimulator` — новый fault point **`mid-transaction`**
    (сбой внутри Kafka-транзакции → abort группы);
  * `OrderEventSender.toRecord` — общая сериализация для blocking
    publish и transactional relay;
* **payment-service / inventory-service**: idempotent producer +
  настраиваемый `isolation.level`; payment — fault point
  **`after-publish`** (краш после бизнес-коммита и публикации
  `PaymentCompleted`, до commit'а offset — классическое at-least-once
  окно);
* тесты:
  * unit — `OutboxRelayTest` (3 сценария transactional: одна транзакция
    на агрегат, mid-transaction → abort + retry группы, два агрегата →
    две транзакции);
  * **`TransactionalOutboxIntegrationTest`** (Docker, Testcontainers):
    transactional outbox + реальный payment-service на `read_committed`:
    (1) два события агрегата — одна транзакция, атомарная видимость,
    по одному каждому; (2) `mid-transaction` → abort: **ничего не
    видно**, после retry группы — ровно по одному; (3)
    `after-publish` → републикация: дубль **погашен** payment-маркером
    (`paymentCount == 1`);
  * **`ExactlyOnceLabIntegrationTest`** (Docker): четыре crash-сценария
    на реальном Kafka (таблица 13.6).

### 13.8 Как проверить

```bash
# 1) unit-тесты (без Docker):
mvn test

# 2) лаборатория delivery semantics (нужен Kafka, без сервисов):
docker compose up -d kafka
mvn -pl exactly-once-lab spring-boot:run
# в логах: 4 блока «=== <РЕЖИМ> ===» с итогами:
#   AT_MOST_ONCE:     lost=1 duplicates=0 effects=59
#   AT_LEAST_ONCE:    lost=0 duplicates=1 effects=61
#   EFFECTIVELY_ONCE: lost=0 duplicates=1 effects=60
#   EOS (Streams):    output=60 unique=60 reprocessed>=1 (abort -> retry)

# 3) transactional outbox end-to-end (Docker, профиль kafka):
# app.outbox.transactional=true
# app.mq.consumer.kafka.isolation-level=read_committed
# a) два события агрегата (create -> cancel сразу) — одна транзакция:
#    payment видит OrderCreated и OrderCancelled атомарно,
#    по одному (assert: paymentCount == 1);
# b) сбой внутри транзакции (POST /internal/outbox/fault/mid-transaction):
#    read_committed consumer НЕ видит ни одного события группы,
#    после retry — ровно по одному;
# c) сбой после commit'а (POST /internal/outbox/fault/after-publish):
#    группа републикуется — дубль погашен бизнес-идемпотентностью
#    (paymentCount == 1, заказ REFUNDED).

# 4) integration-тесты (Docker):
mvn verify   # TransactionalOutboxIntegrationTest, ExactlyOnceLabIntegrationTest
```

### 13.9 Итог этапа: пирамида гарантий

```
            ┌───────────────────────────────────────────────────┐
            │ 5. БИЗНЕС-ИДЕМПОТЕНТНОСТЬ (маркер eventId)       │  <- НЕ убирается никогда
            ├───────────────────────────────────────────────────┤
            │ 4. EOS (Kafka Streams): атомарность input→output  │  <- только внутри контура
            ├───────────────────────────────────────────────────┤
            │ 3. read_committed: aborted-записи невидимы        │  <- только для транзакций
            ├───────────────────────────────────────────────────┤
            │ 2. Transactional producer: commit/abort группы    │  <- атомарная видимость
            ├───────────────────────────────────────────────────┤
            │ 1. Idempotent producer: дедупликация (PID, seq)   │  <- один PID, ~7 дней
            ├───────────────────────────────────────────────────┤
            │ 0. retry + outbox: at-least-once, без потерь      │  <- база (этап 7)
            └───────────────────────────────────────────────────┘
```

Каждый уровень **сужает класс сбоев**, а не отменяет уровень ниже:
idempotent producer убивает дубли «повтора после таймаута», но не
повтор после рестарта с новым PID; транзакции добавляют атомарность,
но не «одна доставка»; `read_committed` скрывает aborted-хвосты, но не
окно crash'а между business-commit и offset-commit. Поэтому маркер
`eventId` в consumer'е остаётся **последним и обязательным** уровнем —
exactly-once уменьшает частоту дублей, идемпотентность — закрывает
последнее окно.

---

## Этап 14: производительность, масштабирование, backpressure и защита зависимостей

> Нагрузка — это не «посмотреть, не упадёт ли». Нагрузка — это способ
> увидеть, **где система сжимается**: кто не успевает, что копится,
> что перегревается. Этап собирает всё, что разбросано по 8E/9/10,
> в единую дисциплину: метрики, настройки, protection-примитивы.

### 14.1 Нагрузочный сценарий

Два размера из задания: **1 000** и **10 000 заказов**; медленный
`payment-service` (шлюз «думает»); несколько consumer'ов (consumer
group из N членов); несколько партиций (`orders.events` — 3).

| Среда | Как прогоняется | Что проверяет |
|---|---|---|
| **Testcontainers (IT)** | `LoadIntegrationTest` (payment-service) | 1 000 заказов через ЖИВОЙ сервис: без потерь, backlog копится и рассасывается, e2e latency, rate limit, breaker CLOSED, DLT пуста, HikariCP-метрики |
| **Testcontainers (IT)** | `LoadLabIntegrationTest` (модуль `load-lab`) | 6 сценариев на чистой Kafka: baseline 1000, load 10000 (slow), баланс consumer group, redelivery без дублей, rate limit, circuit breaker |
| **Локально** | `./scripts/load-test.sh` | 1 000 + волна при остановленном consumer'е; сводка метрик из `/actuator/metrics` |
| **Standalone** | `mvn -pl load-lab spring-boot:run -Dspring-boot.run.args="--app.load.scenario=load10000"` | любой сценарий `load-lab` против любой живой Kafka |

### 14.2 Метрики: что меряем и где

| Метрика | Значение | Где |
|---|---|---|
| `mq.consumer.process.time` | processing time (timer, timer по event/result) | payment-service `/actuator/metrics` |
| `mq.consumer.lag` | lag по партициям (gauge), `sum` — total | там же; формула `endOffset - committedOffset` |
| `mq.queue.depth` | глубина очереди (RabbitMQ-режим) | там же |
| `mq.consumer.messages.received` | входящий throughput (counter) | там же |
| `mq.consumer.throughput` | **обработанный** throughput, msg/s (60s окно) | Этап 14: тикается на успех обработки |
| `mq.consumer.e2e.latency` | **e2e latency**: от `occurredAt` в событии до обработки | Этап 14 (timer) |
| `mq.consumer.errors` / `mq.consumer.error.rate` | ошибки: total и скользящая 60s | этапы 8E/9 |
| `mq.consumer.retries` / `mq.consumer.retry.rate` | retry-попытки: total и rate | этапы 8E/9 |
| `mq.consumer.rate-limit.wait` | **сколько consumer ждал токены** (timer) | Этап 14 |
| `mq.circuit-breaker.state` | 0=CLOSED, 1=OPEN, 2=HALF_OPEN (gauge) | Этап 14 |
| `mq.circuit-breaker.rejected` | fail-fast отказы (counter) | Этап 14 |
| `hikaricp.connections.active` / `.pending` / `hikaricp.connections` | **DB pool usage**: заняты/ждут/весь пул | HikariCP + Micrometer |
| `http.server.requests` | REST throughput/latency | Spring Boot Actuator |

Ключевое различие двух «latency»:
- **processing time** — сколько consumer тратит на само обработку
  (один заказ, от poll до commit);
- **e2e latency** — сколько заказ ждал в общей сложности: очередь +
  backpressure + retry. В спокойной системе p99(e2e) ≈ p99(process);
  под нагрузкой e2e растёт первым — именно её смотрят пользователи.

### 14.3 Backpressure: как система «тормозит», не теряя данные

Идея одна: **брокер — амортизатор**. Когда потребитель медленнее
producer'а, сообщения копятся в брокере (lag/depth растут), а не
теряются и не переполняют память consumer'а. Тормоза:

| Транспорт | Механизм | Настройка |
|---|---|---|
| RabbitMQ | `basic.qos`: брокер отдаёт consumer'у не больше **prefetch** неподтверждённых сообщений; новые — только после ack | `spring.rabbitmq.listener.simple.prefetch: 10`, `concurrency: 2`, `max-concurrency: 4` |
| Kafka | `max.poll.records` — сколько записей за `poll()` (меньше — чаще commit, ниже пик нагрузки на БД); `fetch.min.bytes`/`fetch.max.wait` — батчинг с брокера | `app.mq.consumer.kafka.max-poll-records: 50`, `concurrency: 2` |
| Общее (Этап 14) | **rate limiter на вызов зависимости**: consumer не «гонит» шлюз быстрее, чем тот выдерживает; избыток ждёт (и копируется в брокере) | `app.mq.rate-limit.*` (Kafka-профиль) |

Правильная диагностика: lag растёт **и** throughput consumer'а
ограничен (не падает до 0) — это здоровый backpressure. Lag растёт
**и** throughput = 0 — consumer мёртв/завис (см. инцидент, Этап 10).

### 14.4 Throughput и latency

- **Throughput** (msg/s) — сколько система проходит в целом. Замеряется
  на SUCCESS (обработано и закоммичено), а не на «получено»: получено,
  но висит в retry, — это не throughput.
- **Latency** смотрят **перцентилями** (p50/p95/p99), а не средним:
  среднее скрывает хвост. Если p99(e2e) = 5 c, а p50 = 100 мс — у 1%
  пользователей заказ «зависает» на 5 секунд, и это инцидент.
- Под нагрузкой e2e latency ≈ время ожидания в backpressure: backlog
  1000 сообщений при throughput 100/s → среднее ожидание ~10 с.
  Это не баг — это математика очереди (law of queueing). Либо
  ускоряем consumer, либо добавляем членов группы, либо принимаем latency.

`LoadLabIntegrationTest` печатает и сравнивает обе величины;
`load-lab` считает p50/p95/p99 по каждому сценарию.

### 14.5 Consumer lag: когда норма, когда инцидент

`lag = endOffset - committedOffset` по партиции, total — сумма.

| Ситуация | Lag | Вердикт |
|---|---|---|
| Поток пришёл, consumer в норме | растёт на секунды, падает к 0 | норма (backlog «всплеск») |
| Медленный consumer, стабильный поток | высокий, но throughput > 0 и backlog стабилен | допустимо, но latency выросла — решаем масштабирование |
| Медленный consumer, большой поток (10 000) | растёт до пика, затем монотонно падает к 0 | **норма этапа**: producer уехал, consumer догоняет, потерь нет |
| Consumer упал/завис | растёт бесконечно, throughput = 0 | **инцидент** (этап 10) |
| Lag 0, но e2e p99 большой | 0 | bottleneck не в доставке, а в обработке — смотрим process.time |

Правило: **lag — это долг**. Краткосрочный долг — нормально (брокер —
амортизатор), растущий в бесконечность — нет.

### 14.6 Выбор партиций, consumer'ов, prefetch, batch

| Параметр | Как выбирается в проекте | Почему |
|---|---|---|
| Партиции `orders.events` | **3** | ≥ максимального числа consumer'ов, которые реально планируем (3); каждая партиция — один «поток параллелизма» |
| Consumer'ов (членов группы) | **2–3** (конкурентность listener'а) | больше партиций — нет смысла (лишние члены сидят без работы); меньше — не используем все партиции |
| `max.poll.records` | **50** | баланс: 1 — максимум ack-частоты, минимум throughput; 1000 — пиковая нагрузка на БД и «долгий» offset; 50 — часто коммит, умеренный batch |
| RabbitMQ `prefetch` | **10** | in-flight на один consumer-поток; 1 — максимум backpressure, минимум throughput; 10 — «пакет» для БД-батча |
| `concurrency` (оба транспорта) | **2** (Kafka ≤ партиций; Rabbit — потоки listener'а) | параллельная обработка; ограниченно числом партиций/ядер/пула БД |

**Почему больше партиций НЕ всегда лучше:**
1. Потолок масштабируемости — число consumer'ов: 3 партиции дают не
   больше 3x параллелизма, сколько бы инстансов ни запускали.
2. Больше партиций — больше «хвостов»: при `max.poll.records` и
   rebalance каждая партиция — свой offset, свой backlog; хвост
   самой полной партиции определяет общий lag.
3. Если ключ — `orderId` (у нас: все события заказа в одной партиции),
   партиционирование по ключу даёт **упорядоченность внутри заказа**,
   а не равномерность: горячие клиенты (много заказов) дают горячую
   партицию. Масштабирование «горячего клиента» — не партициями.
4. `partition count` меняется только очисткой топика — это не «ручка
   регулировки на лету». Правильный размер: от целевого пикового
   parallelism, а не «попробуем 32».

**Почему больше consumer'ов НЕ всегда лучше:** член группы получает
партиции по ребалансу; N+1-й consumer в группе из N партиций —
бесполезен и участвует в ребалансах. Параллелизм внутри одного
consumer'а (потоки) не увеличивает число партиций, которые он
обслуживает — он только делит batch.

### 14.7 Как не перегрузить БД

Главное неравенство: **одновременно в работе ≤ concurrency × max.poll.records
сообщений → ≤ concurrency × max.poll.records SQL-операций** → пул
соединений (`hikari.maximum-pool-size`) должен покрывать peak:

```
payment-service:  concurrency=2, max-poll.records=50, pool=10
  worst case: 2 потока × 50 записей = 100 операций в «полёте»,
  но каждый поток берёт соединение только на SQL-момент
  (~1 мс из ~10 мс обработки) → 10 соединений достаточно.
  Метрики: hikaricp.connections.active < 10, .pending ≈ 0.
```

Признак перегрузки пула: `hikaricp.connections.pending > 0` растёт —
потоки ждут соединения, throughput падает, e2e растёт. Лечение:
(а) уменьшить `max.poll.records`/`prefetch` (меньше операций в «полёте»),
(б) увеличить пул (до лимита БД), (в) batching в SQL (N upsert'ов в
одном query вместо N отдельных). **Никогда** не «добавим ещё consumer'ов»
— пул не растёт вместе с ними, и перегрузка станет хуже.

### 14.8 Rate limiting: token bucket (защита зависимости)

`common/resilience/RateLimiter` — классический token bucket:

- `permitsPerSecond` — средняя скорость (токены капают равномерно);
- `burstCapacity` — размер ведра (разрешённый пик: полное ведро
  позволяет мгновенный burst, дальше — не быстрее среднего);
- `acquire()` **блокирует** и возвращает время ожидания — отказов нет,
  есть замедление (backpressure к зависимости);
- потокобезопасен (один экземпляр на все consumer-потоки).

Где стоит: **на стороне consumer'а, перед вызовом зависимости**
(`GatewayResilience.protect()` → `RateLimiter` → `CircuitBreaker` → шлюз).
Почему не на producer'е: producer обычно в порядке — не успевает
зависимость. Замедляем того, кто вызывает.

```yaml
# payment-service (Kafka-профиль), по умолчанию вкл:
app.mq.rate-limit.enabled: true
app.mq.rate-limit.permits-per-second: 10   # шлюз получает ≤ 10 вызовов/с
app.mq.rate-limit.burst-capacity: 20       # пик — до 20 подряд
```

Метрика `mq.consumer.rate-limit.wait` (timer): сумма ожидания =
«сколько backpressure удержал поток». Растёт постоянно — лимит
мал, либо зависимость деградирует (тогда ещё и breaker откроется).

### 14.9 Circuit breaker и retry-лавина

`common/resilience/CircuitBreaker` — три состояния:

```
        failureThreshold сбоев в failureWindow          openDuration
CLOSED ──────────────────────────────> OPEN ─────────────────────────> HALF_OPEN
   ^                                    │  (fast-fail: вызов не доходит
   │                                    │   до зависимости, бросаем
   └────────── half-open probe OK ──────┘   CircuitBreakerOpenException)
                    (probe FAIL -> снова OPEN)
```

- **Fast-fail**: OPEN не «зависает», а мгновенно возвращает
  `CircuitBreakerOpenException` — наследник `TransientException`.
  Consumer видит retryable-ошибку и повторяет позже (bounded retry,
  backoff) — сообщение не теряется, а зависимость не давим.
- **Half-open probe**: один пробный вызов (halfOpenPermits=1); успех —
  CLOSED, неудача — снова OPEN. Зависимость «опрашивается» не потоком
  retry'ов, а одним вызовом.
- **Не сбой**: `NonRetryableException` (отказ платежа — decline)
  НЕ открывает circuit: шлюз ответил, он жив; просто клиент
  не прошёл. (Иначе «плохие клиенты» бы открывали breaker.)
- Метрики: `mq.circuit-breaker.state` (gauge) и
  `mq.circuit-breaker.rejected` (fail-fast отказы, counter).

**Retry-лавина** — когда каждый retry'нутый вызов генерирует новые
вызовы (retry × consumer'ов × партиций), и мёртвый шлюз получает
в 10 раз больше нагрузки, чем был здоров. Три контура защиты
(все в проекте):

1. **Bounded retry** (этап 3): максимум N попыток с backoff
   (`max-retries=3`, `backoff-base=1s` → 1s/2s/4s) — нет бесконечных повторов;
2. **Backoff растёт** — пик retry-потока убывает во времени, а не
   резонирует; retry'ы идут через ту же очередь/топик, а не «в лоб»;
3. **Circuit breaker** (этап 14): после порога сбоев retry'ы вообще
   не доходят до шлюза (fast-fail) — давление падает до нуля.

Итог: шлюз, упавший под нагрузкой, получает во время ремонта
~0 вызовов, а не лавину. После восстановления — один half-open probe.

### 14.10 Нагрузочные сценарии и их проверки

Модуль `load-lab` (чистая Kafka, без Spring) — детерминированные
сценарии, каждый со своими «красными флажками»:

| Сценарий | Параметры | Красные флаги (assert) |
|---|---|---|
| `baseline1000` | 1000, 3 парт., 3 consumer | lost=0, dlt=0, endLag=0, throughput>0 |
| `load10000` (slow) | 10000, 3 парт., 3 consumer, 2 мс/заказ + шлюз 1 мс | **peakLag > total/2** (backlog копился), endLag=0, lost=0 |
| `multipleConsumers` | 600, 3 парт., 3 consumer | каждый член группы ровно 200 (1/3) |
| `redeliveryNoDuplicates` | 100, 1 парт., consumer «крашится» на 50-м | rawDeliveries > 100 (dубли доставки), uniqueEffects=100 (дублей-эффектов нет), lost=0 |
| `rateLimitedGateway` | 100, шлюз 10 мс, лимит 30/s burst 5 | limiterWait > 1 c, duration > 2.5 c, пиковый throughput ≤ 60/s |
| `circuitBreaker` | 30, шлюз «мёртв» 5 первых, threshold 5, open 1.2 c | maxState=OPEN, rejected>0, gatewayCalls < 15 (шлюз защищён), dlt=1, lost=0 |

Каждый сценарий печатает `LoadScenarioOutcome.summary()`:
produced/raw/unique/dlt/lost, throughput (peak/avg), e2e p50/p95/p99,
peak/end lag, per-member, gateway (calls/failures/rejected/maxState).

Без Docker: `GatewaySimulatorTest` (unit: детерминированные сбои,
breaker fast-fail, rate limit) + `mvn -pl load-lab spring-boot:run`
против любой живой Kafka (сценарии: baseline1000 / load10000 / share /
redelivery / rate-limit / breaker).

### 14.11 Итог этапа

- **Backpressure — норма**: медленный consumer не теряет сообщения —
  backlog копится в брокере (lag/depth), потом рассасывается.
  Потери возможны только при неправильных настройках (авто-коммит до
  обработки, бесконечный retry без DLT) — в проекте их нет.
- **Масштабируемость ограничена партициями** (Kafka) и concurrency
  (RabbitMQ); больше инстансов — не равно больше throughput.
- **Защита зависимостей**: rate limiter (не давить здоровый шлюз) +
  circuit breaker (не давить мёртвый) + bounded retry (не лавина).
  Все три — на стороне consumer'а, метрики показывают работу.
- **БД**: concurrency × max.poll.records ≤ что выдерживает пул;
  `hikaricp.connections.pending` — индикатор перегрузки.
- **Метрики отражают нагрузку**: throughput (success-only), e2e
  latency (p50/p95/p99), lag (peak/end), rate-limit wait, breaker
  state/rejected, DB pool — в `LoadIntegrationTest` и
  `LoadLabIntegrationTest` каждая метрика проверяется своим assert'ом.

## Этап 15: безопасность и отказоустойчивость брокеров

До этого этапа брокеры были «открытыми»: любой, кто добирается до
`localhost:9092` / `localhost:5672`, — полный хозяин (чтение, запись,
создание топиков/очередей, удаление). Для продакшена это неприемлемо.
Этап закрывает ТРИ задачи безопасности и ДВЕ задачи отказоустойчивости:

| Задача | Kafka | RabbitMQ |
|---|---|---|
| **Аутентификация** (кто ты) | SASL/PLAIN (имя+пароль по JAAS) | AMQP PLAIN (имя+пароль) |
| **Авторизация** (что можно) | ACL (StandardAuthorizer) | vhost + permissions (configure/write/read) |
| **Шифрование** (канал) | TLS (`SASL_SSL` на всех listener'ах) | AMQPS (`listeners.ssl.default=5671`, 5672 не поднят) |
| **Отказоустойчивость данных** | 3 брокера, RF=3, `min.insync.replicas=2`, `acks=all` | quorum queue (Raft, реплики на 3 узлах, publisher confirms) |

Все секреты, порты и топология — в `security-lab/.../lab/SecurityConstants.java`
(один источник правды для IT, standalone-демо и compose-инфраструктуры).

### 15.1 Три задачи безопасности — и почему они разные

1. **Аутентификация** — «я утверждаю, что я X, докажи». Kafka: механизм
   SASL/PLAIN (пользователь/пароль в JAAS-конфиге клиента и `KAFKA_*_SASL_JAAS_CONFIG`
   брокера). RabbitMQ: AMQP-сообщение `open` с именем/паролем.
2. **Авторизация** — «ты X, и вот что X может». Kafka: ACL — связки
   (ресурс, принципал, операция, ALLOW/DENY). RabbitMQ: vhost (изоляция) +
   permissions — три regexp'а (configure/write/read) на пользователя в vhost'е.
3. **Шифрование** — «чтобы канал не читали». TLS поверх AMQP (AMQPS, 5671)
   и TLS в составе `SASL_SSL` (SASL поверх TLS).

**Ключевой принцип этапа: ПО ОДНОМУ принципу НА РОЛЬ** и минимальные права.
В лаборатории — отдельный пользователь для каждой роли
(`orders-producer`, `orders-consumer`, `payment-consumer`, ...), и никакого
«общего app». Плюс специальный пользователь `intruder` — с Валидными
credentials, но с НУЛЕМ прав: он демонстрирует, что
**аутентификация ≠ авторизация** (войти получилось — сделать ничего нельзя).

> **Важно про SASL/PLAIN**: сам по себе механизм PLAIN НЕ шифрует
> (имя/пароль передаются «как есть» в рамках SASL-обмена). Он безопасен
> только в составе TLS — поэтому все listener'ах `SASL_SSL`, а не `SASL`.
> (Сильные механизмы — SCRAM-SHA-512, OAuthBearer — шифруют/подписывают
> сами, но для учебной лаборатории PLAIN+TLS — нормальный и понятный выбор.)

### 15.2 Kafka: три listener'а, три роли

```
                CONTROLLER://kafka-N:9093   SSL        KRaft-кворум (broker↔controller)
брокер kafka-N  INTERNAL://kafka-N:9094     SASL_SSL   межброкерный (репликация, admin внутри сети)
                EXTERNAL://localhost:1909N  SASL_SSL   клиенты с хоста
```

- **CONTROLLER** — KRaft-кворум из 3 voters (1@kafka-1:9093, 2@kafka-2:9093,
  3@kafka-3:9093); протокол SSL (TLS), межброкерные credentials не нужны —
  кворум защищён самим TLS и сетью.
- **INTERNAL** — межброкерный (репликация) + admin-инструменты внутри
  docker-сети: `KAFKA_INTER_BROKER_LISTENER_NAME=INTERNAL`; SASL-пользователи
  — только `kafka-internal` (репликация) и `admin`.
- **EXTERNAL** — наружу (хост: 19091/19092/19093); в JAAS-конфиге этого
  listener'а — клиентские принципалы: `admin`, `orders-producer`,
  `orders-consumer`, `payments-consumer`, `intruder`.

JAAS-строка PLAIN — просто список `user_X="password"` на listener:

```
KAFKA_LISTENER_NAME_EXTERNAL_SASL_JAAS_CONFIG=
  org.apache.kafka.common.security.plain.PlainLoginModule required \
  user_admin="admin-pass" user_orders-producer="orders-producer-pass" ... ;
```

Авторизация — **StandardAuthorizer** (`KAFKA_AUTHORIZER_CLASS_NAME`);
«суперы» — только `User:admin` и `User:kafka-internal`
(`KAFKA_SUPER_USERS`). Все остальные — строго по ACL.

Конфиг клиента (пример `infra/security/kafka/client-producer.properties`):

```
security.protocol=SASL_SSL
sasl.mechanism=PLAIN
sasl.jaas.config=...PlainLoginModule required username="orders-producer" password=...;
ssl.truststore.location=infra/security/certs/truststore.p12   # наш CA
ssl.endpoint.identification.algorithm=https                   # проверка SAN
```

### 15.3 Kafka ACL: минимальные права на принципал

`AclBinding` = ровно ОДНА связка (ресурс, принципал, операция, ALLOW),
поэтому каждая операция — отдельная строка ACL. Минимальный набор
(создаётся `init-kafka.sh` / `SecureKafkaCluster.baseAcls()`):

| Принципал | Ресурс | Операции | Зачем |
|---|---|---|---|
| `admin` | (весь кластер) | — | super-user: управление топиками/ACL |
| `kafka-internal` | (весь кластер) | — | super: межброкерное воспроизводство/управление |
| `orders-producer` | `orders.events` (TOPIC, LITERAL) | `Write`, `Describe` | писать в СВОЙ топик |
| `orders-consumer` | `orders.events` | `Read`, `Describe` | читать СВОЙ топик |
| `orders-consumer` | группа `orders-consumer-group` | `Read` (fetch offsets), `Write` (commit offsets) | работать consumer group'ом |
| `orders-consumer` | `__consumer_offsets` | `Read`, `Write` | хранить offsets |
| `payments-consumer` | `payments.events` + своя группа + `__consumer_offsets` | то же | симметрично |
| `intruder` | — | — | **ничего**: любой доступ → `TopicAuthorizationException` |

Нюансы, которые ловят именно ACL-проверки (покрыто тестами):

- **producer без `Describe`** не узнаёт метаданные топика и не может
  опубликовать; **consumer без прав на группу** может читать топик,
  но `commitSync()` упадёт (права на группы — отдельные ACL);
- **`__consumer_offsets`** — это тоже топик, и на него нужны ACL
  (Read=получить offsets, Write=записать offsets);
- `Describe` отдельно от `Write` — producer видит метаданные, но не пишет;
- без ACL на топик `describeTopics`/`fetch` отклоняются с
  `TopicAuthorizationException` — это и есть «неавторизованный доступ
  отклонён» из ТЗ.

### 15.4 RabbitMQ: vhost + per-service пользователи + минимальные permissions

Изоляция — по **vhost'ам**: `orders` и `payments`. Права — в рамках vhost'а:

| Пользователь | vhost | configure | write | read | Что может |
|---|---|---|---|---|---|
| `order-producer` | orders | `^orders\.exchange$` | `^orders\.exchange$` | `^$` | только publish в СВОЙ exchange |
| `order-consumer` | orders | `^$` | `^$` | `^orders\.events\.q$` | только consume СВОЮ очередь |
| `payment-consumer` | payments | `^$` | `^$` | `^payments\.events\.q$` | только consume СВОЮ очередь |
| `intruder` | orders | `^$` | `^$` | `^$` | **ничего** (но войти может!) |
| `bootstrap-admin` | — | administrator | — | — | только управление (Management API) |

- **Три regexp'а** — configure (объявлять exchange/queue/binding),
  write (publish в exchange), read (declare/consume queue). `^$` — «ничего».
- **Анонимный доступ запрещён**: пользователь `guest` (единственный, кто
  мог бы ходить без пароля в локальной сети) УДАЛЯЕТСЯ
  (`rabbitmqctl delete_user guest`). Соединение без валидных
  credentials → `ACCESS_REFUSED` (316) ещё на этапе `open`.
- **Только TLS**: в `rabbitmq-secure.conf` есть только
  `listeners.ssl.default = 5671` — обычного TCP 5672 брокер вообще не
  открывает. `ssl_options.verify = verify_peer` +
  `fail_if_no_peer_cert = false` — клиент обязан представить сертификат
  (one-way TLS: сервер требует клиентский сертификат, но не из своего CA —
  достаточно, чтобы сертификат был; для mTLS — `true` + клиентский ключ).
  Клиент проверяет SAN сервера (localhost/rmq-N в сертификате).
- Отказ приходит как **`ACCESS_REFUSED` (reply code 403)** в
  `channel.close` / `connection.close` (AMQP-семантика: отказ — это закрытие
  с кодом 403, а не отдельный класс исключения).

### 15.5 Отказоустойчивость Kafka: 3 брокера, RF=3, min.insync.replicas=2, acks=all

**Почему 3**: большинство (quorum) = 2. С 3 узлами и большинством 2
кластер переживает падение любого ОДНОГО узла.

| Параметр | Значение | Смысл |
|---|---|---|
| `replication.factor` | 3 | у каждого топика 3 реплики (по одной на каждом брокере) |
| `min.insync.replicas` | 2 | запись «валидна» только если её приняли ≥2 реплик из ISR |
| `acks` (producer) | `all` | producer получает ack только когда сообщение записано в ISR, и его размер ≥ `min.insync.replicas` |

Три гарантии, которые складываются:

1. **`acks=all`** — producer не считает сообщение «отправленным», пока
   брокер не подтвердит запись в ISR. Producer НЕ теряет сообщение
   «тихо» — он либо получает ack, либо ошибку (и retry'ит).
2. **`min.insync.replicas=2`** — если в ISR меньше 2 реплик (например,
   упали 2 брокера), брокер ОТКАЗЫВАЕТ в записи
   (`NotEnoughReplicasException`) — лучше явная ошибка, чем «записали
   на одну реплику и потеряли».
3. **RF=3** — при живом большинстве (≥2) у записанного сообщения всегда
   есть ≥2 копии: падение любого одного брокера не теряет данные.

Поведение (покрыто тестами):

- **1 брокер упал** (осталось 2 = большинство): ISR=2 ≥ minISR=2,
  `acks=all` работает, запись и чтение идут — данные не теряются;
- **2 брокера упали** (остался 1): ISR=1 < minISR=2 → `acks=all` получает
  `NotEnoughReplicasException`; после возврата брокеров ISR растёт
  обратно и запись снова возможна. Чтение с оставшейся реплики при этом
  работает (consumer видит уже записанное).

> `acks=all` + `min.insync.replicas=2` — это «не потерять деньги»
> для producer'а. Для полного exactly-once ещё нужны идемпотентность
> и транзакции producer'а — это этап 13.

### 15.6 Quorum queue (RabbitMQ): Raft-репликация + publisher confirms

Обычная (classic) очередь живёт на ОДНОМ узле: узел упал — очередь
(и недоставленные сообщения) недоступна, пока узел не вернётся. **Quorum
queue** (`x-queue-type=quorum`) — реплицированная очередь на Raft:

- сообщение попадает в очередь только после **commit-а большинством
  реплик** (в кластере из 3 — на 2+ узлах);
- каждый узел хранит полный журнал (log) сообщений; consumer читает
  со СВОЕЙ реплики;
- узел, вернувшийся после простоя, **догоняет** журнал по Raft
  (реплицируется от живого узла);
- **publisher confirm** в quorum queue = «сообщение закоммичено
  большинством», а не «принято одним узлом» — confirm здесь сильнее.

В лаборатории `orders.events.q` — quorum (3 реплики), `payments.events.q`
— classic (намеренный контраст: classic быстрее и проще, но не реплицируется).

Поведение (покрыто тестами):

- очередь видит `replicas=3` и `type=quorum` (Management API);
- publisher confirms подтверждают сообщения (закоммичены большинством);
- **1 узел упал**: оставшиеся 2 = большинство — publish+confirm и consume
  продолжаются; поднятый узел возвращается в кластер и догоняет журнал;
  подтверждённые ДО падения сообщения consumer получает (они были на 2+ узлах).

### 15.7 Как проверить

**IT-тесты (Testcontainers, Docker обязателен; без Docker — пропускаются
через `DockerCondition`, как в load-lab)**:

```
mvn -pl security-lab test
```

| Тест | Что доказывает |
|---|---|
| `KafkaSecurityIntegrationTest.intruderCannotPublishToAllowedTopic` | валидные credentials + 0 ACL → `TopicAuthorizationException` |
| `KafkaSecurityIntegrationTest.intruderCannotReadAllowedTopic` | то же для чтения/describeTopics |
| `KafkaSecurityIntegrationTest.producerCanPublishOnlyToAllowedTopic` | 5 событий в `orders.events` (acks=all) → OK; в `payments.events` → отказ |
| `KafkaSecurityIntegrationTest.consumerCanReadOnlyAllowedTopic` | consumer читает 5, `commitSync` OK (групповые ACL); чужой топик/группа → ничего |
| `KafkaSecurityIntegrationTest.acksAllSurvivesBrokerShutdown` | RF=3: 1 брокер down — `acks=all` продолжает доставлять |
| `KafkaSecurityIntegrationTest.minInsyncReplicasRejectsWritesWhenMajorityLost` | 2 брокера down → `NotEnoughReplicasException`; restore → запись снова OK |
| `RabbitSecurityIntegrationTest.tlsConnectionWorks` | AMQPS-handshake проходит (TLS на 5671) |
| `RabbitSecurityIntegrationTest.anonymousAccessIsDisabled` | guest/guest → `ACCESS_REFUSED` (гость удалён) |
| `RabbitSecurityIntegrationTest.crossVhostAccessIsRefused` | user из `orders` не читает очередь из `payments` (vhost-изоляция) |
| `RabbitSecurityIntegrationTest.producerCanWriteButNotRead` | publish OK; consume своей очереди → отказ (read=`^$`) |
| `RabbitSecurityIntegrationTest.consumerCanReadButNotWrite` | consume OK; publish → отказ (write=`^$`) |
| `RabbitSecurityIntegrationTest.intruderWithEmptyPermissionsCannotWriteOrRead` | валидный user с нулём прав — всё отклоняется |
| `RabbitQuorumIntegrationTest.quorumQueueHasReplicasOnAllNodes` | `orders.events.q` — quorum, replicas=3 |
| `RabbitQuorumIntegrationTest.publisherConfirmsDeliveredToRaftGroup` | confirm = закоммичено большинством |
| `RabbitQuorumIntegrationTest.confirmedMessagesSurviveNodeShutdown` | подтверждённые сообщения переживают падение узла |

**Standalone-сценарии** (модуль `security-lab`, против compose-профиля
`security`; нужен Docker + сгенерированные сертификаты):

```bash
# 1) сертификаты (self-signed CA + server.p12 + truststore.p12)
bash infra/security/certs/generate-certificates.sh

# 2) кластеры: 3×Kafka (KRaft, SASL_SSL) + 3×RabbitMQ (AMQPS)
docker compose --profile security up -d

# 3) кластер RabbitMQ + безопасность + топология (один раз)
docker compose --profile security exec rabbitmq-secure-2 /opt/rabbitmq/cluster-rabbit.sh
docker compose --profile security exec rabbitmq-secure-3 /opt/rabbitmq/cluster-rabbit.sh
docker compose --profile security exec rabbitmq-secure-1 /opt/rabbitmq/init-rabbit.sh

# 4) топики + ACL в Kafka (один раз)
bash infra/security/kafka/init-kafka.sh

# 5) сценарии (по одному, каждый поднимает свой сценарий на готовом кластере)
mvn -pl security-lab spring-boot:run -Dspring-boot.run.arguments="--app.security.scenario=kafka-secure"
mvn -pl security-lab spring-boot:run -Dspring-boot.run.arguments="--app.security.scenario=rabbit-secure"
mvn -pl security-lab spring-boot:run -Dspring-boot.run.arguments="--app.security.scenario=rabbit-quorum"
```

Каждый сценарий печатает пронумерованные проверки (1, 2, 3 ...) и бросает
`IllegalStateException` на первом провале — «красный флаг» виден сразу.

**CLI-проверка Kafka** (руками, хост):

```bash
bin/kafka-console-producer.sh --bootstrap-server localhost:19091 \
  --producer.config infra/security/kafka/client-producer.properties \
  --topic orders.events
# (принципал orders-producer: Write+Describe на orders.events)
# в payments.events тот же конфиг получит TopicAuthorizationException
```

### 15.8 Оставшиеся риски (безопасность — не «включил и забыл»)

Даже с включённой безопасностью остаются риски. Их важно понимать:

1. **Self-signed CA** — «доверяем тому, что сделали сами». Если украдут
   CA-ключ (`ca.key`), злоумышленник выпустит сертификат, который все
   клиенты примут. Для продакшена — внешний CA (Let's Encrypt, cert-manager,
   Vault), ротация ключей, mTLS.
2. **Credentials в окружении/JAAS** — пароли лежат в `env` контейнера,
   в compose-файле, в JAAS-строке. Компрометация одного сервиса = компроматация
   его principle. Митигция (этап): ПО ОДНОМУ пользователь НА РОЛЬ + минимальные
   права — украденный `orders-producer` не прочитает `payments.events`. Для
   продакшена — Vault/KMS, ротация, короткие TTL.
3. **TLS не защищает данные на диске** — volume'ы брокеров не зашифрованы.
   Украсть диск (или бэкап) = украсть сообщения. Для продакшена —
   encryption at rest (EBS/KMS, LUKS).
4. **Скомпрометированный брокер** — если взломали САМ брокер, TLS/ACL
   не помогут: злоумышленник видит всё. Митигция — изоляция сети, hardening,
   least privilege у ОС-пользователя брокера, аудит.
5. **Дрейф конфигурации** — кто-то откроет 5672, уберёт authorizer, добавит
   super-user. Митигция — конфигурация как код (compose/infra в репо),
   code review, мониторинг (метрики/алерты на смену конфига).
6. **Доступность ≠ безопасность** — quorum (2/3) и minISR=2 жертуют
   доступностью ради целостности: при потере большинства кластер
   «не мёртв, но не пишет». Это осознанный trade-off (лучше явная ошибка,
   чем потеря данных). Полное расслоение сети может оставить большинство
   без меньшинства (и наоборот).
7. **Classic queue в `payments`** — намеренный контраст: `payments.events.q`
   не реплицируется (обычная очередь). Это упрощение/контраст; в продакшене
   все важные очереди — quorum.
8. **SASL/PLAIN без TLS небезопасен** — повторим ещё раз: сам механизм не
   шифрует. Безопасен только в `SASL_SSL`. Сильные механизмы (SCRAM-SHA-512,
   OAuthBearer) шифруют/подписывают сами — но PLAIN+TLS для учебной
   лаборатории нормальный выбор.

### 15.9 Итог этапа

- **Аутентификация**: per-service пользователи/принципалы (по одному на роль),
  SASL/PLAIN (Kafka) и AMQP PLAIN (RabbitMQ). Анонимный доступ (guest) удалён.
- **Авторизация**: Kafka ACL (минимальные операции на топик/группу/offsets) и
  RabbitMQ vhost + permissions (три regexp'а). `intruder` доказывает: войти ≠ сделать.
- **Шифрование**: TLS на всех listener'ах (Kafka `SASL_SSL` ×3; RabbitMQ AMQPS, 5672 не поднят).
- **Отказоустойчивость Kafka**: 3 брокера, RF=3, `min.insync.replicas=2`, `acks=all`
  → 1 узел down = данные и запись в порядке; 2 down = явная ошибка, не потеря.
- **Quorum queue**: Raft-репликация (3 реплики) + publisher confirms (commit
  большинством); подтверждённые сообщения переживают падение узла, узел догоняет журнал.
- **Оставшиеся риски**: self-signed CA, credentials в env, данные на диске,
  скомпрометированный брокер, дрейф конфигурации, trade-off доступность/целостность.

## Этап 16: Kafka Streams — stateful-обработка (analytics-service)

Все этапы 1–15 — это **producer/consumer-модель**: приложение читает события,
делает что-то в БД и пишет результат дальше. Этап 16 добавляет вторую модель —
**Kafka Streams**: потоковая обработка, где состояние (счётчики, суммы,
окна) живёт ВНУТРИ приложения в state store (RocksDB), а результат — отдельный
поток данных в Kafka.

`analytics-service` (порт **8090**) читает `orders.events` и `payments.events`
и считает аналитику в реальном времени:

| Агрегат | Тип | Результат |
|---|---|---|
| заказы по товарам | count | `orderCount` per product |
| заказы по статусам | count | CREATED / PAID / CONFIRMED / FAILED |
| суммарная оплаченная сумма | sum | `TOTAL = Σ PaymentCompleted.amount` |
| по товарам: оплаченных и сумма | count+sum | `paidCount`, `paidTotal` per product |
| окна заказов по товарам | **windowed** count | `orderCount` per (product, окно 60s) |
| late-события | side output | в `analytics.late` (оригинальный JSON) |

### 16.1 Kafka Streams vs обычный consumer: когда что нужно

| | Обычный consumer (этапы 2–15) | Kafka Streams (этап 16) |
|---|---|---|
| Состояние | В БД (PostgreSQL) | В local state store (RocksDB) + changelog в Kafka |
| Результат | Запись в БД (+ outbox-событие) | Новое Kafka-событие (поток → поток) |
| Граница состоятельности | Транзакция БД (outbox) | Kafka-транзакция (EOS v2) |
| Скорость | Ограничена БД (queries, pool) | Память + disk-local, миллисекунды |
| Реагирование | Секунды (обратный путь в БД) | Миллисекунды (streaming) |
| Когда нужно | БИЗНЕС-состояние: заказы, платежи, инвентарь | REALTIME-аналитика, CTE, агрегаты, alerting, enrichment |

**Ключевой принцип**: Kafka Streams НЕ заменяет БД-сервисы — они дополняют.
Заказ/платёж по-прежнему живут в PostgreSQL (источник истины). Streams — это
**вторичный, производный** вид данных (статистика), который можно пересчитать
с нуля из топиков в любой момент.

### 16.2 Topology

```
orders.events ──┬─► [parse+peek] ─► KStream<EventView>
                │      ├─► watermark per product (KTable reduce max, store orders-event-time)
                │      │        └─ join (stream-table) ─► late-отсечка (grace 5s)
                │      │             ├─ late ──► analytics.late
                │      │             └─ fresh ─┬─► orderCount per product (KTable reduce +1)
                │      │                       ├─► statusCounts per status (KTable reduce +1)
                │      │                       └─► windowed (tumbling 60s) reduce +1 ─► analytics.order.windows
                │      └─► [join orderCount + paidTotal + paidCount] ─► product-stats (final store)
                │                                                        └─► analytics.product.stats
payments.events ─► [parse+peek] ─► PaymentCompleted ─┬─► paidTotal (KTable aggregate +, store paid-total)
                │                                     ├─► paidCount per product (KTable reduce +1)
                │                                     └─► paidTotal per product (KTable aggregate +)
                │
paid.total (TOTAL) ─► analytics.paid.total
```

Реализация — `AnalyticsTopology`: KStream/KTable, `groupByKey`, `reduce`,
`aggregate`, `join` (KStream-KTable для watermark, KTable-KTable inner-join
для финальной таблицы), tumbling window. Имя приложения = `applicationId`
(`app.streams.application-id`, по умолчанию `mq-analytics`): оно участвует в
именах consumer group и changelog-топиков.

### 16.3 State store и changelog (KIP-217)

State store — это **локальный RocksDB-файл** (`app.streams.state-dir`, по
умолчанию `data/analytics-streams`) на диске узла Streams. Каждый mutation
(+/изменение/удаление записи) дублируется в **changelog-топик** Kafka —
`<applicationId>-<store>-changelog` (например, `mq-analytics-product-order-counts-changelog`).

Зачем это нужно:

1. **Recovery**: stateDir стёрт (узел умер, диск сгорел) → Streams пересоздаёт
   store, читая changelog-топик от начала. Данные не теряются — они в Kafka.
2. **Rebalance**: при переносе задачи (partition → другой поток/узел) состояние
   восстанавливается из changelog на новом месте.
3. **External read**: любой потребитель (в т.ч. другой сервис) может читать
   changelog как обычный Kafka-топик и получать CDC-поток изменений состояния.

Queryable store: запущенный Streams позволяет читать своё состояние напрямую
(`KafkaStreams.store(StoreQueryParameters...)`) — так работает `GET /state`
analytics-service и IT-тесты. В этой версии API queryable stores возвращают
сырые байты — декодируем сами.

### 16.4 Windowing и late events

**Окна** (`tumbling 60s`, grace 5s): агрегаты, «сгруппированные по времени».
Окно `[t0, t0+60s)` закрывается, когда watermark оконного store (максимум
event-time по партиции) проходит `конец окна + grace`. Записи окна —
`OrderWindowStat{productId, startMs, endMs, orderCount}` в
`analytics.order.windows` (key = productId, window в JSON).

**Late events**: окно без grace закрывается сразу после `endMs` — и тогда
«опоздавшее» событие (event-time в прошлом) попадает в уже закрытое окно.
Мы делаем жёстче и **до окон**: у каждого товара свой **watermark**
(`max(eventTime)` по событиям этого товара, store `orders-event-time`).
Событие LATE, если `eventTime + grace < watermark(productId)` (grace 5s —
допускаем небольшую «рассинхронизацию» event-time между партициями).

Почему per-product, а не глобальный watermark? Глобальный max по всем товарам
был бы жесток: медленный поток событий по товару X (например, события X идут
через другую, задерживающуюся систему) «заблокировал бы» все остальные товары.
Per-product watermark изолирует задержки.

Логика late-отсечки — в чистом классе `LateCheck` (покрывается юнит-тестами без
Kafka): first/freshest/within-grace/beyond-grace/zero-grace/future.

Late-событие уезжает в **`analytics.late`** (оригинальный JSON, key = orderId),
и НЕ попадает в агрегаты: его «окно» уже закрыто, пересчитывать итог
ретроспективно — значит ломать гарантию «закрытое окно заморожено».

**Важно про timestamp extraction**: Kafka Streams по умолчанию использует
`record.timestamp()` (time-время записи в топик). Для event-time semantics
нужен `TimestampExtractor` — мы читаем `occurredAt` из envelope
(`EnvelopeTimestampExtractor`), а если он нет — fallback на partition timestamp.

### 16.5 Exactly-once (EOS v2)

`processing.guarantee = exactly_once_v2` (default). Что это даёт:

- Каждый `commitIntervalMs` (500ms) Streams **открывает и коммитит Kafka-
  транзакцию**: все outgoing-записи (статистика) + changelog-записи +
  consumer offsets — **в одной транзакции, атомарно**.
- Потребители outgoing-топиков с `isolation.level=read_committed` видят либо
  ВСЁ изменение состояния, либо НИЧЕГО (нет «половинчатой» статистики).
- При рестарте после crash: offsets откатываются на последний committed
  point, state store — на последнюю committed-версию (changelog от той же
  точки) → **состояние и offsets согласованы**, пересчёт идемпотентный
  (count/sum ассоциативны и коммутативны).

Почему это работает именно с count/sum? Сложение счётчиков **ассоциативно** и
**коммутативно**: порядок и количество повторов (в пределах одного commit
boundary) не влияют на результат. Если бы агрегат был `min`/`max` по времени
или «последнее значение» — replay ломал бы его (потому что replay
перечитывает ВСЕ сообщения, включая «старые», а не только новые).

### 16.6 Replay и восстановление state

**Replay** — пересчитать статистику с нуля из всех событий: `POST /replay`.

Шаги (в `StreamsManager.replay()`):
1. Stop Streams (закоммитить offsets, закрыть state stores).
2. `Admin.listOffsets(earliest)` + `Admin.alterConsumerGroupOffsets` →
   offsets consumer group = 0 (начало топика).
3. Удалить stateDir (RocksDB-файлы).
4. Стартовать Streams заново: он прочитает ВСЕ события с начала и пересчитает
   state stores с нуля.

Результат: **те же значения, что до replay** (не «смазанные»/удвоенные) —
потому что агрегаты count/sum идемпотентны к повторному пересчёту. Это
главное отличие от «просто докинуть события»: Streams не накапливает,
а пересчитывает.

**Recovery** — stateDir стёрт (сбой), но offsets и changelog в Kafka:
`stop → rm -rf stateDir → start`. Streams восстановит каждый store,
прочитав его changelog-топик от начала (KIP-217). Статистика НЕ теряется,
потому что changelog содержит ВСЕ mutation'ы с начала жизни приложения.
Это и есть главная разница Streams vs «state в БД»: здесь БД (RocksDB) —
кэш, Kafka (changelog) — источник истины.

**Когда что использовать**:
- **Replay** — когда источник истины (события в Kafka) изменился: исправлены
  старые события, добавлены новые (например, «был потерянный батч»), или
  логика агрегации поменялась (новая версия topology).
- **Recovery** — автоматический процесс (Streams сам делает при старте), если
  stateDir потерялся. Отдельным действием не нужен, но полезно понимать.

### 16.7 Метрики

`/actuator/prometheus` (порт 8090) exposes стандартные Kafka Streams metrics
(`stream-task-*`, `rocksdb-impl-estimate-num-entries` и т.д.) + собственные
агрегаторы (на `StreamsMetrics`/`StreamsMetricsState`):

| Метрика | Что меряем |
|---|---|
| `app.streams.input.rate` / `.total` | Входящие msg/s и total (peek до parse — даже битые) |
| `app.streams.output.rate` / `.total` | Исходящие msg/s (статистика) |
| `app.streams.late.total` | Late-события (ушли в analytics.late) |
| `app.streams.e2e.latency` | От `occurredAt` (event-time) до обработки (timer) |
| `app.streams.state.entries` | Размер state store (записи в RocksDB, по store) |
| `app.streams.commit.interval.ms` | Среднее время между commit'ами (из growth changelog-offset'ов) |

Commit interval меряем так: каждый тик (1s) сэмплируем latest offsets трёх
changelog-топиков (product-stats-final, order-status-counts, paid-total) и
суммируем. Рост суммы = «commit произошёл, и он что-то изменил».

### 16.8 API

| Endpoint | Что делает |
|---|---|
| `GET /health` | `UP/DOWN`, threads, stateDir, processing.guarantee |
| `GET /topology` | Описание topology (sources/processors/sinks) |
| `GET /state` | Снимок state stores (queryable store) + offsets consumer group |
| `GET /metrics` | Ключевые метрики (input/output/late/state/commit interval) |
| `POST /replay` | Replay: offsets→earliest + stateDir удалить + restart |

### 16.9 Тесты

**Юнит** (`LateCheckTest`, 6 тестов): логика late-отсечки без Kafka — first /
freshest / within-grace / beyond-grace / zero-grace / future.

**Интеграция** (`AnalyticsIntegrationTest`, Testcontainers Kafka 3.7, идёт ПО
ПОРЯДКУ, общее состояние): поднимает Kafka, стартует Streams вручную (тот же
граф, что в Spring), производит события и проверяет:
1. **statefulAggregation** — 8 событий (6 заказов, 2 платежа) → product.stats
   p1={2,1,100.50}, p2={2,1,250.00}; paid.total=350.50; status.counts
   CREATED=4, PAID=1, CONFIRMED=1; order.windows p1=2, p2=2 (окно закрыто);
   state store через queryable store; changelog-топики созданы.
2. **lateEventsGotoLateTopic** — O7 (p3, t+100s) + P3 (p3, t+101s) поднимают
   watermark p3; O8 (p3, t0) → **late**: уходит в `analytics.late` (оригинальный
   JSON, key=orderId) и НЕ попадает в агрегаты (p3.orderCount=1, а не 2);
   своевременное O7 НЕ в late.
3. **replayRecomputesSameStats** — `POST /replay`: offsets→earliest + stateDir
   удалён + restart. В НОВЫХ записях product.stats (offset > endOffset до
   replay) p1={2,1,100.50}, p2={2,1,250.00} — **те же значения, не удвоенные**;
   store: p1=2, p3=1, CREATED=4 (не 4/2/8).
4. **stateRecoveryFromChangelog** — stop, stateDir удалить, start. Store
   восстановлен из changelog: p1=2, p3=1, CREATED=4, TOTAL=350.50; новое
   событие (O9 OrderPaid) → PAID=2 (поток жив).

### 16.10 Запуск

```bash
docker compose up -d kafka
# analytics (порт 8090) — отдельный терминал:
mvn -pl analytics-service spring-boot:run

# посмотреть topology / state / метрики:
curl -s localhost:8090/topology | jq
curl -s localhost:8090/state | jq
curl -s localhost:8090/metrics | jq

# replay (пересчитать с нуля):
curl -X POST -s localhost:8090/replay | jq
```

Произвести события: любой producer в `orders.events` / `payments.events`
(например, order-service/payment-service в Kafka-режиме, или
`infra/kafka/kafka-produce.sh`). Статистика появится в
`analytics.product.stats`, `analytics.status.counts`, `analytics.paid.total`,
`analytics.order.windows`; late-события — в `analytics.late`.

### 16.11 Итог этапа

- **Kafka Streams** — потоковая обработка с локальным состоянием (RocksDB)
  и changelog в Kafka (KIP-217). Состояние — кэш, Kafka — источник истины.
- **Toplogy**: KStream (parse) → KTable (watermark, counts, sums, windows)
  → KTable-KTable join (final product-stats) → sink (analytics.*).
- **Windowing**: tumbling 60s + grace 5s. Окно закрывается по watermark
  оконного store. **Late events** (per-product watermark + grace) →
  `analytics.late`, в агрегаты не попадают.
- **Exactly-once (EOS v2)**: commit interval 500ms, outgoing + changelog +
  offsets в одной Kafka-транзакции. Состояние и offsets согласованы после
  crash.
- **Replay**: offsets→earliest + stateDir удалить + restart → те же значения
  (count/sum идемпотентны). **Recovery**: stateDir удалить, start → store
  восстановлен из changelog (KIP-217).
- **Метрики**: input/output rate, late, e2e latency (event-time), state size,
  commit interval. Prometheus + Grafana (профиль `observability`).
- **Когда Streams НЕ нужен**: бизнес-состояние (заказ/платёж) — в БД (этапы
  1–15). Streams — для realtime-аналитики, агрегатов, CTE, alerting, где
  результат — поток, а не запись в БД.

## Этап 17: Kafka Connect — мост между Kafka и внешним миром (connect-lab)

> Connect-lab — standalone-модуль + IT (как load-lab, security-lab):
> сценарии против живого compose-профиля `connect`, те же сценарии в
> Testcontainers. Никаких kafka-connect-зависимостей в лаборатории:
> worker управляется через REST API, «правда» проверяется независимо
> (Kafka-темы/offsets + прямой SQL в Postgres).

### 17.1 Что такое Kafka Connect и когда он нужен

Kafka Connect — фреймворк для переноса данных **между Kafka и внешними
системами** (БД, файлы, SaaS, поиск) без написания своего consumer'а:

| | Свой consumer (этапы 5–8) | Kafka Connect (этап 17) | Kafka Streams (этап 16) |
|---|---|---|---|
| Что делает | бизнес-логика + запись в БД | «труба»: тема ⇄ система | потоковая трансформация/агрегация |
| Код | Java-сервис | конфиг (JSON/YAML) | Java (topology) |
| Типовые сценарии | saga, статусы, идемпотентность | CDC (Debezium), выгрузка в DW/S3/GCS, репликация БД | аналитика, агрегаты, CTE, join двух потоков |
| State | БД | offsets + DLQ | RocksDB + changelog |

Правило выбора: **бизнес-решения — свой consumer/Streams; механика
переноса (особенно «просто копирую из/в систему») — Connect**.

### 17.2 Worker и REST API (управление без библиотек)

Worker — процесс, который держит коннекторы и их задачи. Управляется
обычным HTTP (порт 8083):

```
GET    /                          → {"version":"3.7.2",...}
GET    /plugins                   → доступные классы коннекторов
POST   /connectors                → {"name":"...","config":{...}}  (создать)
GET    /connectors/{name}         → status: RUNNING/PAUSED/FAILED/PENDING + tasks
PUT    /connectors/{name}/pause   → пауза      PUT .../resume → продолжить
DELETE /connectors/{name}         → удалить
GET    /metrics                   → метрики worker'а (Micrometer-JSON)
```

`ConnectRestClient` в лаборатории — это ~150 строк на JDK `HttpClient`:
доказательство, что «управление Connect» — не магия, а REST. Поэтому
лаборатория **не подключает kafka-connect-артефакты**: коннекторы живут
в worker'е, а мы только шлём конфиги и проверяем результат независимо.

Образ worker'а — тот же vanilla `apache/kafka:3.7.0`: дистрибутив содержит
коннекторы из коробки (connect/file, connect/jdbc + JDBC-драйверы)
под `plugin.path=/opt/kafka/connect`. Worker запускается командой
`kafka-connect.sh` (distributed mode; в KRaft-контексте аргумент `docker-run`
заменяет ZK-конфигурацию) — официальный сценарий использования этого образа.

### 17.3 Source: file → topic (FileStreamSource)

Коннектор читает строки файла (bind-mount: лаборатория пишет `stream.txt`
на хосте, worker читает в контейнере) и кладёт каждую строку в тему:

- **формат записей** — «диалект» Connect: `{"schema":{...},"data":"line-N"}`
  (`value.converter=JsonConverter, schemas.enable=true`), а не наш envelope;
- **file-offsets** хранятся во внутреннем топике `connect-offsets`
  (consumer group worker'а): дописали в файл +5 строк → в тему ушло ровно 5
  записей (не 25): коннектор читает с запомненного смещения, а не с начала;
- коннектор — long-running «хвост»: он не «сконвертировал файл и умер»,
  а наблюдает за файлом (как tail -f).

Проверка в сценарии: 10 строк → 10 записей; append +5 → всего 15.

### 17.4 Sink: topic → Postgres (JdbcSink)

20 записей в `connect.sink.orders` (JSON-struct с schema) → таблица
`orders_sink` в Postgres:

- **DDL из schema**: `auto.create=true` + `auto.evolve=true` — колонки
  создаются из полей struct'а (id int4, name varchar, amount float8);
- **upsert по key**: `insert.mode=upsert` + `pk.mode=record_key` —
  primary key — key записи (`key`-колонка, VARCHAR); одинаковый key
  **перезаписывает** строку;
- offsets sink'а коммитятся в `connect-offsets` (`offset.flush.interval.ms`),
  consumer group sink'а = имя коннектора.

Проверка: 20 записей → 20 строк (SQL `SELECT COUNT(*)` — независимо от
worker'а); схема таблицы логируется через information_schema.

### 17.5 Semantics: at-least-once + idempotent upsert = effectively-once

Connect **не даёт** Kafka-транзакции (EOS) между «прочитать» и «написать
в БД» — гарантия delivery у sink'а at-least-once: после сбоя/перезапуска
записи между последним коммитом offsets и crash'ем **прочитаны заново**.
Дубли в БД исключает **идемпотентность самого sink**:

1. sink в паузе; committed offsets sink-группы сбрасываем в 0
   (KIP-106: `listConsumerGroupOffsets` + `alterConsumerGroupOffsets` —
   та же механика, что replay в analytics-service, только руками);
2. backlog вырастает до 20 — task начнёт читать с НАЧАЛА топика;
3. resume: все 20 записей обработаны повторно;
4. строк в таблице — **20, а не 40**: upsert по key перезаписал.

Это «effectively-once» на уровне данных (аналог этапа 13, но для внешних
систем: идемпотентность — на стороне sink, а не на стороне БД-маркера).

### 17.6 Poison record: почему поток падает — и как его спасти (DLQ)

Битая запись (не JSON вовсе) при дефолтных настройках
(`errors.tolerance=none`):

1. converter не может десериализовать → task **FAILED**;
2. следующая нормальная запись (`after-1`) **замирает в топике** —
   её партиция стоит на poison-записи: одна битая запись остановила весь поток;
3. lag sink'а растёт — это сигнал «нужно вмешаться» (как lag-инцидент этапа 10).

Правильная конфигурация для потоков, которые «должны идти всегда»:

```
errors.tolerance=all                      # не ронять task на ошибочных записях
errors.deadletterqueue.topic.name=connect.dlq
errors.deadletterqueue.context.headers.enable=true
errors.log.enable=true
errors.retry.delay.max.ms=500
```

Результат (проверен в сценарии):

- поток **идёт дальше**: `after-1` доставлена в таблицу, lag=0;
- poison-запись в `connect.dlq` **с контекстом**: оригинальное значение
  (чтобы починить/повторить) + заголовки `connect-error-class`,
  `connect-error-message`, `connect-attempt`, `connect-topics`, `connect-partition`,
  `connect-offset` (откуда она пришла);
- метрика worker'а `task-error-total` растёт — ошибки видны в мониторинге.

### 17.7 Pause/Resume: записи копятся, не теряются

`PUT /connectors/{name}/pause` → consumer задачи останавливается,
offsets не двигаются. Пришедшие за 10 записей копятся в топике
(lag = 10). `resume` → задача добирает весь backlog: в таблице +10 строк,
lag=0, ни одной потери, ни одного дубля. Так обновляют sink без downtime
(например, при смене схемы БД) и разгружают зависимость.

### 17.8 Внутренние топики и метрики

Distributed mode (3 внутренних топика, все проверяются в сценарии):

| Топик | Что хранит | Зачем |
|---|---|---|
| `connect-offsets` | source- и sink-offsets всех коннекторов | восстановление смещений после рестарта (аналог __consumer_offsets) |
| `connect-configs` | конфиги коннекторов | единый источник конфигурации для кластера worker'ов |
| `connect-status` | статусы задач | мониторинг/управление в распределённом режиме |

Лаборатория измеряет то, что важно на проде:

- **lag** = Σ(endOffset − committedOffset) по партициям (Admin API,
  `listConsumerGroupOffsets`) — метрика здоровья sink'а;
- **/metrics** worker'а — `task-error-total` (poison учтён), counts;
- **offsets на самом деле пишутся**: `connect-offsets` и `connect-status`
  не пусты после сценария.

### 17.9 Тесты

**Unit (без Docker, `ConnectRestClientTest`, 11 тестов)** — fake-worker на
JDK `HttpServer` (`com.sun.net.httpserver`): что клиент шлёт (метод/путь/
тело POST {name,config}) и как разбирает ответы (tasks[].state, 404 → null,
metrics-массив). Находится баг, который не покрыть IT: `List.of(...).contains(null)`
→ NPE в ожидании статуса (unknown connector).

**IT (Testcontainers, `ConnectLabIntegrationTest`, 9 упорядоченных шагов)**:

- Kafka — `apache/kafka:3.7.0` (KRaft) с **двумя listener'ами**: INTERNAL
  (alias `kafka-internal:9092` — для worker'а) и EXTERNAL (host-mapped — для
  лабораторий); Postgres 16 (alias `pg-internal:5432`);
- **worker — тот же image `apache/kafka:3.7.0`, но CMD заменён на
  `kafka-connect.sh ... docker-run`** (vanilla-дистрибутив содержит file+jdbc
  коннекторы); bind-mount хостового каталога для file-source;
- шаги [0]..[8] — тот же код, что standalone (`ConnectScenarios`):
  чистый старт → plugins → file→topic (10, append→15) → sink 20 строк →
  reset offsets (20, не 40) → poison (FAILED, after-1 замерла) →
  DLQ (after-1 доставлена, poison в connect.dlq, lag=0) →
  pause/resume (31 строка, без потерь) → метрики/внутренние топики/lag=0.

Без Docker IT пропускаются (`DockerCondition`), unit-тесты работают.

### 17.10 Запуск

```bash
# 1) стек: Kafka + Connect worker + Postgres (профиль connect)
docker compose --profile connect up -d

# 2) лаборатория (все шаги [0]..[8])
mvn -pl connect-lab spring-boot:run

#    только часть шагов (например, после ручных правок)
mvn -pl connect-lab spring-boot:run -Dspring-boot.run.arguments="--app.connect.steps=1,2,3"

# 3) ручная инспекция (пока профиль поднят)
curl localhost:8083/connectors
curl localhost:8083/metrics?name=task-error-total
psql "postgresql://connect:connect@localhost:15432/connectdb" -c "SELECT * FROM orders_sink LIMIT 5"

# 4) убрать
docker compose --profile connect down -v
```

Полезные ручные проверки (то, что делает лаборатория автоматически):

```bash
# статус sink-коннектора (tasks[0].state: RUNNING/PAUSED/FAILED)
curl -s localhost:8083/connectors/orders-jdbc-sink-dlq | python -m json.tool

# DLQ-записи (poison + заголовки контекста)
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic connect.dlq --from-beginning

# offsets sink-коннектора (connect-offsets: key = sourcePartition, value = offset)
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic connect-offsets --from-beginning
```

### 17.11 Итог этапа

- **Kafka Connect** — управляемые «трубы» между Kafka и внешними системами:
  конфиг вместо кода; worker'ы держат коннекторы и задачи.
- **Source** (file→topic): формат {schema,data}, file-offsets в
  `connect-offsets`, append (не re-read). **Sink** (topic→Postgres):
  DDL из schema, upsert по key, offsets sink-группы = имя коннектора.
- **Semantics**: at-least-once доставка + идемпотентный sink (upsert) =
  effectively-once в данных: reset offsets в 0 → reprocess → строк не
  прибавилось (20, не 40).
- **Poison record**: дефолт (tolerance=none) — task FAILED, поток замер
  (нормальные записи за ним не доставляются). Лечение — DLQ:
  `errors.tolerance=all` + `errors.deadletterqueue.*` → поток идёт,
  битые записи в `connect.dlq` с заголовками connect-error-*.
- **Pause/resume** — без потерь и дублей (записи копятся, lag растёт,
  после resume — 0).
- **Наблюдаемость**: внутренние топики (offsets/configs/status),
  `/metrics` worker'а, lag = end − committed.
- **Где Connect, где не Connect**: выгрузка/CDC/репликация — Connect;
  бизнес-логика — свой consumer (этапы 5–8); realtime-агрегаты — Streams
  (этап 16).

