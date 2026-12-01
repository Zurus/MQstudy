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
| **4** | **RabbitMQ: routing — direct, topic, fanout (платежи — direct, доменные события — topic, аудит — fanout)** | ✅ **текущий** |
| 5 | Transactional outbox (publisher confirms уже есть с этапа 3), идемпотентность в БД | ⏳ |
| 6 | Kafka: topics, partitions, keys, consumer groups | ⏳ |
| 7 | Kafka: дубли, идемпотентность, DLQ | ⏳ |
| 8 | Saga с компенсациями | ⏳ |
| 9 | Наблюдаемость: Micrometer, Prometheus, Grafana | ⏳ |
| 10 | (опц.) финальная полировка | ⏳ |

Каждый этап — git-тег `stage-N`, независимо запускаемый, с зелёными тестами.

## Стек

Java 17, Spring Boot 3.3, Maven (multi-module), PostgreSQL 16, **RabbitMQ 3.13
(management UI)**, Docker Compose, JUnit 5, Testcontainers.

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
├── docker-compose.yml       # профили: postgres, rabbitmq (сейчас), kafka, observability
├── infra/postgres/init.sql  # создаёт paymentdb (orderdb создаётся через POSTGRES_DB)
├── common/                  # общие контракты и инфраструктура сообщений:
│   └── src/.../common/
│       ├── (root)           #   события OrderCreated/PaymentCompleted, RabbitConstants
│       │                    #   (топология: main/retry/DLQ), MqProperties (retry, confirms),
│       │                    #   DTO ручных платежей
│       ├── errors/          #   иерархия ошибок: TransientException,
│       │                    #   NonRetryableException (+ PoisonMessageException),
│       │                    #   EventPublishException
│       └── publishing/      #   ConfirmingPublisher (publisher confirms, сырой AMQP)
├── order-service/           # :8080 — заказы
│   └── src/.../order/
│       ├── api/             # controller, DTO, ProblemDetail, GlobalExceptionHandler
│       │                    #   (EventPublishException → 500)
│       ├── domain/          # Order, OrderStatus
│       ├── persistence/     # JPA repository
│       ├── events/          # RabbitConfig (топология main/retry/DLQ),
│       │                    #   OrderEventPublisher (publisher confirms),
│       │                    #   PaymentCompletedListener (manual ack + retry/DLQ),
│       │                    #   DeadLetterListener (DLQ: логирование)
│       └── service/         # OrderService (createOrder + handlePaymentCompleted)
└── payment-service/         # :8081 — платежи
    └── src/.../payment/
        ├── api/             # controller ручных платежей, simulator-хуки, ProblemDetail
        ├── domain/          # Payment
        ├── persistence/     # JPA repository
        ├── events/          # RabbitConfig (топология main/retry/DLQ),
        │                    #   OrderCreatedListener (manual ack + retry/DLQ),
        │                    #   PaymentEventPublisher (publisher confirms)
        ├── service/         # PaymentService (handleOrderCreated + ручные платежи)
        └── simulator/       # симуляция сбоев шлюза (fail-all / decline-all)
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

## Тесты

```bash
mvn verify                 # все тесты всех модулей (нужен Docker)
mvn -pl common verify            # контракты JSON-событий
mvn -pl order-service verify     # только order-service
mvn -pl payment-service verify   # только payment-service
```

Интеграционные тесты поднимают **PostgreSQL и RabbitMQ через Testcontainers**
(`postgres:16-alpine`, `rabbitmq:3.13-management-alpine`) и используют реальные
Flyway-миграции. E2E-тест order-service поднимает **настоящий** payment-service
в той же JVM (случайный порт, вторая БД, тот же брокер) и гоняет полный
событийный путь. Для проверки сообщений «в воздухе» E2E-тест объявляет
«шпионскую» очередь `it.spy-events` (binding на оба routing key) и читает из
неё копии событий.

Если Docker-демон недоступен, интеграционные тесты **пропускаются** (disabled),
unit-тесты исполняются — сборка не падает.

### Список тестов (этап 3)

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
