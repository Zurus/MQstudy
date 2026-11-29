# mq-study — учебный проект: брокеры сообщений на Java

Постепенное освоение **RabbitMQ** и **Apache Kafka** на практике:
producer/consumer, очереди и exchange, ack/retry/DLQ, outbox,
partitions/keys/consumer groups, идемпотентность, saga, наблюдаемость.

## Дорожная карта этапов

| Этап | Тема | Статус |
|---|---|---|
| 0 | ТЗ, план, доменная модель, события, REST API, план тестов | ✅ (согласован в переписке) |
| 1 | HTTP-фундамент: order-service + payment-service, PostgreSQL, JPA, Flyway | ✅ |
| **2** | **RabbitMQ: producer/consumer, exchange, queue, binding, manual ack** | ✅ **текущий** |
| 3 | RabbitMQ: retry, DLQ, идемпотентность | ⏳ |
| 4 | Transactional outbox, publisher confirms | ⏳ |
| 5 | Kafka: topics, partitions, keys, consumer groups | ⏳ |
| 6 | Kafka: дубли, идемпотентность, DLQ | ⏳ |
| 7 | Saga с компенсациями + inventory-service | ⏳ |
| 8 | Наблюдаемость: Micrometer, Prometheus, Grafana | ⏳ |
| 9 | (опц.) notification-service, финальная полировка | ⏳ |

Каждый этап — git-тег `stage-N`, независимо запускаемый, с зелёными тестами.

## Стек

Java 17, Spring Boot 3.3, Maven (multi-module), PostgreSQL 16, **RabbitMQ 3.13
(management UI)**, Docker Compose, JUnit 5, Testcontainers.

## Архитектура (этап 2 — асинхронная интеграция через RabbitMQ)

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

### Как сымитировать сбой платёжного шлюза

`POST http://localhost:8081/internal/simulator/fail-all`
(отмена: `DELETE` по тому же адресу). Тогда платёж по событию станет `FAILED`,
события `PaymentCompleted` не будет, и заказ останется `CREATED`
(сценарий, который закрываем retry/DLQ/сообщениями об ошибке на этапе 3).

### Ограничения этапа 2 (что осознанно НЕ сделано — будет позже)

1. **Нет publisher confirms**: «опубликовал» ≠ «брокер сохранил». Падение брокера
   во время публикации теряется событием → заказ зависнет в `CREATED`
   (этап 4: publisher confirms + transactional outbox).
2. **Две независимые записи** (БД заказа + брокер) по-прежнему не атомарны —
   тот же outbox на этапе 4.
3. **Нет retry и DLQ**: если обработка упала, брокер просто передоставит сообщение
   (цикл «падение → redelivery»). Управляемый retry с DLQ — этап 3.
4. **Идемпотентности нет**: только «предварительная» проверка дубля по `orderId`.
   Атомарная идемпотентность — этап 3.
5. **События транзитные** (не persistent): перезапуск брокера = потеря «висящих»
   сообщений. Durability сообщений — этап 3.
6. **Сбоя платежа «не слышно»**: события `PaymentFailed` нет, заказ после
   срыва оплаты остаётся `CREATED` навсегда (этап 3).

(Напоминание, почему ушли от HTTP этапа 1: синхронная блокировка потоков,
требование доступности payment-service в момент заказа, отсутствие retry
и журнала событий — см. git-историю README.)

## Структура репозитория

```
mq-study/
├── pom.xml                  # parent (Spring Boot 3.3, Testcontainers BOM)
├── docker-compose.yml       # профили: postgres, rabbitmq (сейчас), kafka, observability
├── infra/postgres/init.sql  # создаёт paymentdb (orderdb создаётся через POSTGRES_DB)
├── common/                  # общие контракты: события OrderCreatedEvent/PaymentCompletedEvent,
│                            # RabbitConstants (topology), DTO ручных платежей
├── order-service/           # :8080 — заказы
│   └── src/.../order/
│       ├── api/             # controller, DTO, ProblemDetail
│       ├── domain/          # Order, OrderStatus
│       ├── persistence/     # JPA repository
│       ├── events/          # RabbitConfig, OrderEventPublisher,
│       │                    # PaymentCompletedListener (manual ack)
│       └── service/         # OrderService (createOrder + handlePaymentCompleted)
└── payment-service/         # :8081 — платежи
    └── src/.../payment/
        ├── api/             # controller ручных платежей, simulator-хуки, ProblemDetail
        ├── domain/          # Payment
        ├── persistence/     # JPA repository
        ├── events/          # RabbitConfig, OrderCreatedListener (manual ack),
        │                    # PaymentEventPublisher
        ├── service/         # PaymentService (handleOrderCreated + ручные платежи)
        └── simulator/       # симуляция сбоев платёжного шлюза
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
# Создать заказ. ВАЖНО (этап 2): ответ возвращается СРАЗУ со статусом CREATED,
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

# Сбой платёжного шлюза: платёж FAILED, заказ ОСТАЁТСЯ CREATED (этап 2)
curl -s -X POST  http://localhost:8081/internal/simulator/fail-all
curl -s -X POST http://localhost:8080/api/orders \
  -H 'Content-Type: application/json' \
  -d '{"customerId": "customer-2", "amount": 10.00}'
curl -s -X DELETE http://localhost:8081/internal/simulator/fail-all
```

Ошибки возвращаются в формате RFC 7807 ProblemDetail (`400` — валидация,
`404` — не найдено).

### 4. Посмотреть RabbitMQ Management UI

Откройте **http://localhost:15672** (логин/пароль `app`/`app`):

- **Exchanges** → `orders.exchange` (topic): видно, сколько сообщений прошло;
- **Queues** → `payments.order-created` и `orders.payment-completed`:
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

### Список тестов (этап 2)

| Тест | Что проверяет |
|---|---|
| `EventJsonTest` (3) | JSON-контракт событий: поля, `amount` как число, `occurredAt` ISO-8601, round-trip сериализации/десериализации |
| `PaymentServiceTest` (7) | unit: `handleOrderCreated` → `PENDING → COMPLETED` + публикация `PaymentCompleted` (с переносом `correlationId`); дубль по `orderId` → игнор; сбой шлюза → `FAILED` без события; ручные платежи |
| `OrderCreatedListenerTest` (2) | manual ack: `basicAck` после успеха; при ошибке обработки — **без** ack |
| `PaymentApiIntegrationTest` (4) | REST+PostgreSQL+RabbitMQ: создание платежа 201+`COMPLETED`; сбой шлюза → `FAILED`; 400; 404 |
| `OrderServiceTest` (9) | unit: создание → `CREATED` + `OrderCreated` со всеми полями; `correlationId` из заголовка / генерация; `handlePaymentCompleted`: `CREATED → PAID`, неизвестный заказ, повтор — no-op; `get`/`list` |
| `PaymentCompletedListenerTest` (2) | manual ack: `basicAck` после успеха; при ошибке — без ack |
| `OrderApiIntegrationTest` (6) | **E2E через RabbitMQ**: ответ 201 `CREATED` сразу → заказ становится `PAID`; платёж `COMPLETED` в БД payment-service; сообщения в очереди (шпион) — валидный JSON, один `correlationId` во всех событиях; сбой шлюза → платёж `FAILED`, заказ остаётся `CREATED`; 400; 404; список |
| `OrderApiWithoutConsumerIntegrationTest` (1) | payment-service не запущен → заказ остаётся `CREATED`, событие ждёт в `payments.order-created` (контраст с этапом 1: HTTP давал мгновенный `FAILED`) |

## Критерий готовности этапа 2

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
