# Задача 28: Recovery (DLT replay, Outbox replay, Recovery endpoint)

> Блок: **Продвинутый** | Тег: `task28` | Тест: `Task28Test` | Docker: да (Kafka, 2× Postgres)

## Цель

Восстановление: 4 сценария — (a) рестарт consumer'а без потерь; (b) DLT replay: gateway down -> DLT RETRY_EXHAUSTED -> POST /internal/dlq/{dlt}/replay -> ровно 1 платёж; повторный replay — без дублей; (c) Kafka down -> outbox копится (PENDING/FAILED) -> POST /internal/outbox/replay {includeFailed:true} -> outbox PROCESSED, платёж COMPLETED, ровно 1 OrderCreated; (d) GET /internal/recovery у обоих сервисов (service, startedAt, uptimeSeconds, components).

## Теория (5–10 минут)

- Replay — «перечитать и переиздать» накопленные события. ДВЕ точки replay: DLT (сообщения, которые «умерли») и outbox (события, которые не ушли).
- DLT replay: читает DLT-тему (ключ: eventId), переиздает в исходную тему. Идемпотентность (15/16) гарантирует: повторный replay = no-op.
- Outbox replay: операторский сброс FAILED->PENDING + принудительный прогон relay (includeFailed=true).
- Recovery endpoint — «снимок здоровья» для оператора: что живёт, что накопилось (DLQ/outbox), uptime. База для runbook'а (docs/RUNBOOK-8F.md).
- Все 4 сценария — «день-2» эксплуатации: что делать, когда что-то упало.

## ТЗ (что нужно сделать)

- DlqReplayController: POST /internal/dlq/{dltTopic}/replay (eventIds опц.) -> ReplayView(requested, republished, failed).
- OutboxReplayController: POST /internal/outbox/replay {includeFailed} -> ReplayView.
- RecoveryController: GET /internal/recovery -> service, startedAt, uptimeSeconds, dlq, components (order: + outbox).

## Тест (что проверяет)

- (a) consumer down + N записей -> up -> N обработаны, без дублей (1 платёж/заказ).
- (b) gateway down -> RETRY_EXHAUSTED в DLT; up + replay -> 1 платёж, 1 маркер, 1 PaymentCompleted; повторный replay — без дублей.
- (c) Kafka down -> 201 + outbox PENDING/FAILED; up + replay(includeFailed) -> PROCESSED, COMPLETED, ровно 1 OrderCreated в теме.
- (d) /internal/recovery у payment и order: 200, поля (service/startedAt/uptimeSeconds; у order — components).

## Как работает тест

TestKafkaBroker.stop()/startBroker(); PaymentSimulator.gatewayDown()/clearGatewayDown(); REST /internal/* (только как «операторский вход»); проверка — SQL/Kafka/management.

## Подсказки (спойлер)

<details>
<summary>раскрыть</summary>

- Replay — ОПЕРАТОРСКОЕ действие (не «само по себе»): эндпоинты /internal — для оркестрации/админа, НЕ для клиентов.
- (b) «повторный replay без дублей» — проверка идемпотентности (15/16) в экстремальном режиме: событие уже обработано, replay-копия — no-op.

</details>

## Эталонное решение (сниппеты из reference/v1.0)

Полный просмотр файла эталона (ветка `main` / тег `reference/v1.0` — эталон, не изменять):

```bash
git show reference/v1.0:common/src/main/java/com/example/mq/common/dlq/DlqReplayController.java
git show reference/v1.0:order-service/src/main/java/com/example/mq/order/api/OutboxReplayController.java
git show reference/v1.0:common/src/main/java/com/example/mq/common/recovery/RecoveryController.java
```

Ключевые места:

- `common/src/main/java/com/example/mq/common/dlq/DlqReplayController.java` — `replay`
- `order-service/src/main/java/com/example/mq/order/api/OutboxReplayController.java` — `replay`
- `common/src/main/java/com/example/mq/common/recovery/RecoveryController.java` — `recovery`

## Самопроверка

- curl /internal/recovery — JSON-снимок.
- psql: outbox.status / payments.status после replay.

## Подшаг «Ваш тест»

Добавь ассерт: после replay(includeFailed) outbox НЕ содержит FAILED (все PROCESSED).
