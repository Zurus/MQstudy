# Задача 29: Финальный учебный инцидент

> Блок: **Продвинутый** | Тег: `task29` | Тест: `Task29Test` | Docker: да (Kafka, 2–4× Postgres); Prometheus/Grafana — ручная (compose observability)

## Цель

Большой поток -> Kafka down -> outbox копит -> Kafka up -> догон; gateway down -> DLT -> up + replay; recovery endpoint подтверждает: DLQ=0, outbox.failed=0. Деньги не теряются, дублей платежей нет, поток не блокируется.

## Теория (5–10 минут)

- «Учебный инцидент» — комбинированный сценарий: несколько сбоев ВМЕСТЕ, как в проде. Цель — не «написать код» (он уже есть), а «пройтись по runbook'у»: что случилось -> что делаем -> как подтверждаем.
- Последовательность: (1) Kafka down -> заказы создаются, outbox копится («потеря» не происходит — outbox, 17); (2) Kafka up -> replay -> догон; (3) gateway down -> DLT (14); (4) gateway up + replay (28); (5) recovery endpoint (28) — «всё чисто».
- Критерии «успеха»: (а) ни одного потерянного заказа; (б) ни одного дубля платежа; (в) lag=0, DLT=0, outbox.failed=0 в конце.
- Post-mortem (docs/POSTMORTEM-*) — фиксация «что/почему/как чинили/что улучшим». Runbook (docs/RUNBOOK-8F.md) — «что делать по шагам».

## ТЗ (что нужно сделать)

- Сценарий из 5 фаз (см. theory). Операторские действия — только через /internal/* (replay) и simulator'ы.

## Тест (что проверяет)

- Kafka down -> заказы 201, outbox PENDING/FAILED; up + outbox replay -> PROCESSED, платёж COMPLETED, ровно 1 OrderCreated в теме.
- gateway down -> RETRY_EXHAUSTED в DLT; up + DLT replay -> 1 платёж, 1 маркер, 1 PaymentCompleted; повторный replay без дублей.
- GET /internal/recovery (payment + order): 200, DLQ=0, outbox.failed=0.

## Как работает тест

Полный набор: TestKafkaBroker (down/up), PaymentSimulator (gatewayDown/clearGatewayDown), ServiceApps (3-4 сервиса), SQL/Kafka/management-проверки на каждом этапе.

## Подсказки (спойлер)

<details>
<summary>раскрыть</summary>

- Этот тест — «генеральная репетиция» инцидента. Если он зелёный — система «готовит к сбоям».
- Критерий «деньги не теряются»: count(payments) == count(orders) по COMPLETED в конце.

</details>

## Эталонное решение (сниппеты из reference/v1.0)

Полный просмотр файла эталона (ветка `main` / тег `reference/v1.0` — эталон, не изменять):

```bash
git show reference/v1.0:payment-service/src/main/java/com/example/mq/payment/events/KafkaOrdersEventsListener.java
git show reference/v1.0:order-service/src/main/java/com/example/mq/order/outbox/OutboxRelay.java
```

Ключевые места:

- `payment-service/src/main/java/com/example/mq/payment/events/KafkaOrdersEventsListener.java` — `processOrderCreated`
- `order-service/src/main/java/com/example/mq/order/outbox/OutboxRelay.java` — `class OutboxRelay`

## Самопроверка

- Grafana: таймлайн метрик (lag, dlq, outbox) во время инцидента.
- psql: итоговые статусы (все COMPLETED/CONFIRMED, DLT пуст, outbox PROCESSED).

## Подшаг «Ваш тест»

Добавь ассерт: в конце lag=0 И DLQ=0 И outbox.failed=0 (все три «нуля»).

## Мета-задача

Есть Task29MetaTest (@Tag meta): «схематичный» мета-тест — описать финальный инцидент без реализации (только структура сценария).
