# Задача 22: Версионирование событий (Event Versioning)

> Блок: **Продвинутый** | Тег: `task22` | Тест: `Task22Test` | Docker: да (Kafka, 2× Postgres)

## Цель

Эволюция схем: consumer принимает OrderCreated v1..v4 (backward compat, диапазон [oldest, current]); несовместимое ТЕЛО -> DLT SCHEMA_VIOLATION; версия вне диапазона -> DLT UNSUPPORTED_EVENT_VERSION.

## Теория (5–10 минут)

- События — КОНТРАКТ producer'а и consumer'а. Эволюция: добавлять поля можно (optional), менять ТИП/смысл — нельзя (несовместимость).
- Backward compatibility: новый consumer читает СТАРЫЕ события. Диапазон версий [oldestVersion, currentVersion] — из EventContracts (контракт).
- JSON Schema (contract/schemas/*.json) — формальный контракт: amount: number, orderId: string... Валидация НА CONSUMER'Е (защита от «чужого» producer'а).
- Почему «amount строкой» — несовместимость: Jackson МОГ бы сам привести строку к числу (маскировка бага). JSON Schema — строгий контракт.

## ТЗ (что нужно сделать)

- EventSchemaRegistry: загрузка contract/schemas/*.json + validatePayload.
- KafkaConsumerPipeline.processVersioned: проверка версии (EventContracts) + схемы -> success/SCHEMA_VIOLATION/UNSUPPORTED_EVENT_VERSION.

## Тест (что проверяет)

- OrderCreated v1..v4 (ручные конверты) -> все обработаны (4 платежа).
- amount строкой -> DLT (SCHEMA_VIOLATION); v5 -> DLT (UNSUPPORTED_EVENT_VERSION).
- Дубль eventId -> 1 платёж (идемпотентность не сломана).

## Как работает тест

Ручные JSON-конверты старых версий (payload без новых полей). DLT-заголовки x-dl-reason — причина.

## Подсказки (спойлер)

<details>
<summary>раскрыть</summary>

- ВЕРСИЯ — в конверте (eventVersion), СХЕМА — по (eventType, version). v1 и v4 OrderCreated — РАЗНЫЕ схемы.
- «Сначала версию, потом схему»: v5 — сразу UNSUPPORTED (схему v5 и нет, и не надо).

</details>

## Эталонное решение (сниппеты из reference/v1.0)

Полный просмотр файла эталона (ветка `main` / тег `reference/v1.0` — эталон, не изменять):

```bash
git show reference/v1.0:common/src/main/java/com/example/mq/common/contract/EventSchemaRegistry.java
git show reference/v1.0:common/src/main/resources/contract/schemas/OrderCreated-v4.json
```

Ключевые места:

- `common/src/main/java/com/example/mq/common/contract/EventSchemaRegistry.java` — `class EventSchemaRegistry`
- `common/src/main/resources/contract/schemas/OrderCreated-v4.json` — `amount`

## Самопроверка

- kafka: DLT-записи с x-dl-reason=SCHEMA_VIOLATION / UNSUPPORTED_EVENT_VERSION.
- psql: 4 платёжа (v1-v4), 0 по битым.

## Подшаг «Ваш тест»

Добавь ассерт: v1-конверт (без channel) обработан (backward: старое поле не обязательно).
