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
| **7** | **Transactional outbox (Kafka-режим: событие пишется в outbox в той же транзакции, что и заказ; relay публикует из outbox в Kafka, retry + backoff + FAILED)** | ✅ **текущий** |
| 8 | Saga с компенсациями | ⏳ |
| 9 | Наблюдаемость: Micrometer, Prometheus, Grafana | ⏳ |
| 10 | (опц.) финальная полировка | ⏳ |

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
├── docker-compose.yml       # профили: postgres, rabbitmq, kafka (apache/kafka KRaft), observability
├── infra/
│   ├── postgres/init.sql    # создаёт paymentdb/inventorydb/auditdb (orderdb — через POSTGRES_DB)
│   └── kafka/kafka-view.sh  # «простой UI» Kafka: topics/partitions/offsets/groups/tail/send
├── common/                  # общие контракты и инфраструктура сообщений:
│   └── src/.../common/
│       ├── (root)           #   события (OrderCreated/PaymentCompleted/OrderPaid/OrderCancelled/
│       │                    #   InventoryReserved/InventoryFailed), RabbitConstants,
│       │                    #   KafkaConstants (топики/группы/DLT-заголовки),
│       │                    #   MqProperties (retry, confirms), DTO ручных платежей
│       ├── errors/          #   иерархия ошибок: TransientException,
│       │                    #   NonRetryableException (+ PoisonMessageException),
│       │                    #   EventPublishException
│       ├── publishing/      #   ConfirmingPublisher (publisher confirms, сырой AMQP)
│       └── rabbit/          #   RabbitTopology — общие объявления топологии (этап 4)
├── order-service/           # :8080 — заказы
│   └── src/.../order/
│       ├── api/             # controller, DTO, ProblemDetail, GlobalExceptionHandler,
│       │                    #   ConsumerFaultSimulatorController (этап 6: сбой до/после маркера),
│       │                    #   OutboxFaultSimulatorController (этап 7: сбой вокруг outbox/relay)
│       ├── domain/          # Order, OrderStatus, ProcessedPaymentEvent (маркер eventId, этап 6)
│       ├── persistence/     # JPA repository (+ ProcessedPaymentEventRepository, этап 6;
│       │                    #   + OutboxEntryRepository, этап 7)
│       ├── simulator/       # ConsumerFaultSimulator (этап 6) + OutboxFaultSimulator (этап 7:
│       │                    #   one-shot «краш» вокруг outbox: after-order-save / after-publish)
│       ├── events/          # Rabbit: RabbitConfig, RabbitOrderEventPublisher, PaymentCompletedListener,
│       │                    #   DeadLetterListener (manual ack + retry/DLQ);
│       │                    #   Kafka (этап 5): KafkaConfig (KafkaAdmin + NewTopic-бёны;
│       │                    #   с этапа 7 — MqProperties/OutboxProperties, max.block.ms),
│       │                    #   KafkaOrderEventPublisher (с этапа 7 — OrderEventSender, ходит
│       │                    #   в брокер только из relay), KafkaPaymentCompletedListener,
│       │                    #   KafkaDeadLetterListener (manual offsets + DLT)
│       ├── outbox/          # Этап 7: transactional outbox — OutboxEntry (таблица outbox),
│       │                    #   OutboxEventType/OutboxStatus, OrderEventSender (порт к брокеру),
│       │                    #   OutboxOrderEventPublisher (реализация OrderEventPublisher:
│       │                    #   пишет событие в outbox, а не в Kafka), OutboxRelay
│       │                    #   (scheduled poll → publish с ack → PROCESSED / retry+backoff / FAILED),
│       │                    #   OutboxProperties (app.outbox.*)
│       └── service/         # OrderService (createOrder + handlePaymentCompleted + cancel;
│                            #   этап 6: маркер eventId в одной транзакции с markPaid;
│                            #   этап 7: событие пишется в outbox в той же транзакции, что и заказ)
├── payment-service/         # :8081 — платежи
│   └── src/.../payment/
│       ├── api/             # controller ручных платежей, simulator-хуки, ProblemDetail,
│       │                    #   ConsumerFaultSimulatorController (этап 6)
│       ├── domain/          # Payment, ProcessedOrderEvent (маркер eventId, этап 6)
│       ├── persistence/     # JPA repository (+ ProcessedOrderEventRepository, этап 6)
│       ├── events/          # Rabbit: RabbitConfig, OrderCreatedListener, PaymentEventPublisher;
│       │                    #   Kafka (этап 5): KafkaConfig, KafkaOrderCreatedListener,
│       │                    #   KafkaPaymentEventPublisher, KafkaDeadLetterListener
│       ├── service/         # PaymentService (processOrderCreated + ручные платежи;
│       │                    #   этап 6: маркер eventId в одной транзакции с платёжной операцией)
│       └── simulator/       # симуляция сбоев шлюза (fail-all / decline-all) +
│                            #   ConsumerFaultSimulator (этап 6)
├── inventory-service/       # :8082 — резерв товаров (RabbitMQ topic, этап 4)
├── notification-service/    # :8083 — уведомления (RabbitMQ topic, полиглотовая очередь, этап 4)
└── audit-service/           # :8084 — аудит (RabbitMQ fanout, этап 4)
```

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

### Список тестов (актуальный, этап 5)

Всего: **97 тестов** (74 unit + 23 интеграционных на Testcontainers).

| Модуль | Unit | Интеграционные (Docker) |
|---|---|---|
| `common` | 14 (`EventJsonTest` 5, `MqPropertiesTest` 4, `ConfirmingPublisherTest` 5) | — |
| `payment-service` | 21 (`PaymentServiceTest` 11 — `processOrderCreated` + идемпотентность; `OrderCreatedListenerTest` 10 — таблица ошибок RabbitMQ-consumer'а) | 4 (`PaymentApiIntegrationTest`) |
| `inventory-service` | 4 (`InventoryServiceTest`) | — |
| `notification-service` | 5 (`OrderEventListenerTest`) | — |
| `audit-service` | 3 (`AuditListenerTest`) | — |
| `order-service` | 23 (`OrderServiceTest` 14, `PaymentCompletedListenerTest` 9) | 23 (`KafkaIntegrationTest` 7, `OrderApiIntegrationTest` 6, `RouteIntegrationTest` 6, `ReliabilityIntegrationTest` 2, `OrderApiWithoutConsumerIntegrationTest` 1, `PublisherFailureIntegrationTest` 1) |

Ключевые интеграционные классы (детали — в разделах «Этап 3», «Этап 4», «Этап 5»):

| Тест | Что проверяет |
|---|---|
| `OrderApiIntegrationTest` (6) | **E2E через RabbitMQ**: 201 `CREATED` → `PAID`; платёж `COMPLETED` в paymentdb; JSON событий (шпион-очередь) + один `correlationId`; retry E2E; 400/404/список |
| `ReliabilityIntegrationTest` (2) | **retry/DLQ на реальном RabbitMQ**: transient → 4 доставки → DLQ с `x-retry-count=3`+`x-death`; non-retryable → сразу DLQ |
| `PublisherFailureIntegrationTest` (1) | publisher confirms: broker down → `POST /api/orders` 500, заказ в БД — потеря не молчаливая |
| `RouteIntegrationTest` (6) | **routing (этап 4)**: direct/topic/fanout, «чужой» ключ не течёт, сбой inventory не блокирует других consumer'ов |
| `KafkaIntegrationTest` (7) | **Kafka (этап 5)**: полный путь OrderCreated→PaymentCompleted→PAID; один `orderId` → одна партиция; разные `orderId` → распределение; два consumer'а в группе делят партиции; перезапуск consumer'а с закоммиченного offset; transient → retry → DLT; non-retryable → сразу DLT |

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
