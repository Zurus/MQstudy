# mq-study — учебный проект: брокеры сообщений на Java

Постепенное освоение **RabbitMQ** и **Apache Kafka** на практике:
producer/consumer, очереди и exchange, ack/retry/DLQ, outbox,
partitions/keys/consumer groups, идемпотентность, saga, наблюдаемость.

## Дорожная карта этапов

| Этап | Тема | Статус |
|---|---|---|
| 0 | ТЗ, план, доменная модель, события, REST API, план тестов | ✅ (согласован в переписке) |
| **1** | **HTTP-фундамент: order-service + payment-service, PostgreSQL, JPA, Flyway** | ✅ **текущий** |
| 2 | RabbitMQ: producer/consumer, exchanges, routing | ⏳ |
| 3 | RabbitMQ: ack, retry, DLQ, идемпотентность | ⏳ |
| 4 | Transactional outbox, publisher confirms | ⏳ |
| 5 | Kafka: topics, partitions, keys, consumer groups | ⏳ |
| 6 | Kafka: дубли, идемпотентность, DLQ | ⏳ |
| 7 | Saga с компенсациями + inventory-service | ⏳ |
| 8 | Наблюдаемость: Micrometer, Prometheus, Grafana | ⏳ |
| 9 | (опц.) notification-service, финальная полировка | ⏳ |

Каждый этап — git-тег `stage-N`, независимо запускаемый, с зелёными тестами.

## Стек

Java 17, Spring Boot 3.3, Maven (multi-module), PostgreSQL 16, Docker Compose,
JUnit 5, Testcontainers. RabbitMQ и Kafka подключаются на своих этапах.

## Архитектура (этап 1)

```
 ┌─────────┐  POST /api/orders   ┌───────────────┐  POST /api/payments   ┌──────────────────┐
 │ client  │ ──────────────────► │ order-service │ ────────────────────► │ payment-service  │
 │ (curl)  │ ◄────────────────── │     :8080     │ ◄──────────────────── │       :8081      │
 └─────────┘  201 OrderResponse  └───────┬───────┘  PaymentResponse      └────────┬─────────┘
     (POST /api/payments,                │ JPA                                    │ JPA
      GET /api/payments/{id} —           ▼                                        ▼
      тоже для client)            ┌────────────┐                            ┌────────────┐
                                  │ PostgreSQL │                            │ PostgreSQL │
                                  │  orderdb   │                            │ paymentdb  │
                                  └────────────┘                            └────────────┘
```

**Поток создания заказа (этап 1, синхронный):**
1. `POST /api/orders` → order-service сохраняет заказ `CREATED` (транзакция 1, закоммичена).
2. order-service вызывает payment-service: `POST /api/payments {orderId, amount}`.
3. payment-service «обрабатывает платёж» синхронно (имитация платёжного шлюза)
   и возвращает `COMPLETED` или `FAILED`.
4. order-service обновляет статус заказа: `PAID` (транзакция 2) или `FAILED`.

**Как сымитировать сбой шлюза:** `POST http://localhost:8081/internal/simulator/fail-all`
(отмена: `DELETE` по тому же адресу). Учебный аналог chaos-инженерии —
позволяет детерминированно проверять сценарии отказа.

### Ограничения текущей HTTP-интеграции (почему дальше идём в брокеры)

1. **Синхронная блокировка.** Поток Tomcat order-service ждёт payment-service до ответа;
   падение/тормоз одного сервиса тянет за собой другой (каскадная нагрузка).
2. **Общая доступность.** Чтобы создать заказ, payment-service должен быть жив прямо сейчас.
   Нет «доставим позже»: сбой = заказ сразу `FAILED`, без retry.
3. **Две независимые записи.** Статус `CREATED` уже закоммичен до вызова платежа.
   Если order-service упадёт между шагом 1 и шагом 4 — заказ зависнет в `CREATED`
   навсегда (никакого «переслать» у HTTP нет). С этапа 4 решаем transactional outbox.
4. **Нет журнала событий.** Нигде не зафиксировано «что произошло» для других сервисов
   (уведомления, аналитика). С этапа 2 появятся доменные события.
5. **Point-to-point дублирование.** Каждый новый потребитель платежа потребовал бы
   своего HTTP-вызова от order-service.

## Структура репозитория

```
mq-study/
├── pom.xml                  # parent (Spring Boot 3.3, Testcontainers BOM)
├── docker-compose.yml       # профили: postgres (сейчас), rabbitmq, kafka, observability
├── infra/postgres/init.sql  # создаёт paymentdb (orderdb создаётся через POSTGRES_DB)
├── common/                  # общие DTO-контракты (PaymentRequest/Response, статусы)
├── order-service/           # :8080 — заказы
│   └── src/.../order/
│       ├── api/             # controller, DTO, ProblemDetail
│       ├── domain/          # Order, OrderStatus
│       ├── persistence/     # JPA repository
│       ├── payment/         # PaymentClient (RestClient)
│       ├── service/         # OrderService (бизнес-логика)
│       └── config/          # RestClient + таймауты
└── payment-service/         # :8081 — платежи
    └── src/.../payment/
        ├── api/             # controller, simulator-хуки, ProblemDetail
        ├── domain/          # Payment
        ├── persistence/     # JPA repository
        ├── service/         # PaymentService
        └── simulator/       # симуляция сбоев платёжного шлюза
```

## Запуск

Требования: Java 17, Maven 3.9+, Docker.

### 1. Поднять PostgreSQL

```bash
docker compose --profile postgres up -d
docker compose --profile postgres ps        # дождаться healthy
```

Создаются БД `orderdb` и `paymentdb` (логин/пароль: `app`/`app`, порт 5432).

### 2. Запустить сервисы (два терминала)

```bash
# сначала payment-service
mvn -pl payment-service spring-boot:run

# затем order-service
mvn -pl order-service spring-boot:run
```

Проверка здоровья:
```bash
curl -s http://localhost:8080/actuator/health
curl -s http://localhost:8081/actuator/health
```

### 3. Проверить API через curl

```bash
# Создать заказ (успешная оплата) -> ожидается status: "PAID"
curl -s -X POST http://localhost:8080/api/orders \
  -H 'Content-Type: application/json' \
  -d '{"customerId": "customer-1", "amount": 250.00}'

# Получить заказ по id (id взять из ответа выше)
curl -s http://localhost:8080/api/orders/<ORDER_ID>

# Список заказов
curl -s http://localhost:8080/api/orders

# Платёж напрямую
curl -s -X POST http://localhost:8081/api/payments \
  -H 'Content-Type: application/json' \
  -d '{"orderId": "<UUID>", "amount": 100.00}'
curl -s http://localhost:8081/api/payments/<PAYMENT_ID>

# Сценарий отказа платёжного шлюза
curl -s -X POST  http://localhost:8081/internal/simulator/fail-all   # включить сбои
curl -s -X POST http://localhost:8080/api/orders \
  -H 'Content-Type: application/json' \
  -d '{"customerId": "customer-2", "amount": 10.00}'                  # -> status: "FAILED"
curl -s -X DELETE http://localhost:8081/internal/simulator/fail-all   # выключить сбои

# Сценарий «payment-service недоступен» (остановить payment-service)
curl -s -X POST http://localhost:8080/api/orders \
  -H 'Content-Type: application/json' \
  -d '{"customerId": "customer-3", "amount": 99.99}'                  # -> status: "FAILED"
```

Ошибки возвращаются в формате RFC 7807 ProblemDetail (`400` — валидация, `404` — не найдено).

## Тесты

```bash
mvn verify                 # все тесты всех модулей (нужен Docker)
mvn -pl order-service verify        # только order-service
mvn -pl payment-service verify      # только payment-service
```

Интеграционные тесты поднимают PostgreSQL через Testcontainers (образ `postgres:16-alpine`)
и используют реальные Flyway-миграции. E2E-тест order-service поднимает **настоящий**
payment-service в той же JVM на случайном порту и проверяет реальный HTTP-обмен.

Если Docker-демон недоступен, интеграционные тесты **пропускаются** (disabled),
unit-тесты исполняются — сборка не падает.

### Список тестов (этап 1)

| Тест | Что проверяет |
|---|---|
| `PaymentServiceTest` (4) | unit: успех → `COMPLETED`; симулятор сбоя → `FAILED`; `get` найден/не найден |
| `PaymentApiIntegrationTest` (4) | REST+PostgreSQL: создание платежа 201+`COMPLETED`; сбой шлюза → `FAILED`; валидация 400; 404 |
| `OrderServiceTest` (7) | unit: платёж `COMPLETED` → заказ `PAID`; `FAILED`/сбой транспорта → `FAILED`; `PENDING` → остаётся `CREATED`; `get`/`list` |
| `OrderApiIntegrationTest` (5) | E2E: заказ → `PAID` и строка `COMPLETED` в БД payment-service; сбой шлюза → `FAILED`; 400 валидация; 404; список |
| `OrderApiWithoutPaymentIntegrationTest` (1) | payment-service «выключен» (закрытый порт) → заказ `FAILED` |

## Критерий готовности этапа 1

- [x] `mvn verify` зелёный (unit + integration, Testcontainers).
- [x] `docker compose --profile postgres up -d` + запуск сервисов + curl-сценарии работают.
- [x] Миграции — Flyway, `ddl-auto: validate`.
- [x] README: запуск, тесты, curl, схема, ограничения HTTP.
- [x] Тег `stage-1`.
