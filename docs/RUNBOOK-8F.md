# Runbook 8F: восстановление и replay (Kafka-режим)

> Когда сервисы «легли» или что-то «заклинило»: как понять, что
> случилось, и как вернуть систему в рабочее состояние **без потери и
> без дублирования бизнес-эффектов**. Сопровождает README, раздел
> «Этап 8F». Работает в Kafka-режиме (`app.kafka.enabled=true`);
> RabbitMQ-режим восстановления не имеет (очереди брокера — единственное
> место хранения событий, «replay» там = пересылка из очереди, а
> outbox в нём не используется).

## 0. Главный принцип: почему всё это безопасно

Система построена на двух независимых гарантиях (этапы 5–8B):

1. **At-least-once доставка.** Offset коммитится только ПОСЛЕ успешной
   обработки; outbox публикует, пока брокер не подтвердит; DLT
   append-only. Событие может быть доставлено **несколько раз**.
2. **Идемпотентность по `eventId`.** Каждый consumer хранит маркер
   `eventId` (таблицы `processed_*_events`, PK) и бизнес-ключи
   (уникальные ограничения). Повторная доставка того же события —
   **no-op** (результат: `DUPLICATE`, в метриках `mq.processed.messages`).

Поэтому **replay — безопасная операция по построению**: переслать
событие в топик = просто дать consumer'у ещё одну попытку. Дубль
погасит маркер. Единственное, чего делать НЕЛЬЗЯ, — менять `eventId`
при reпубликации (см. §8).

## 1. «Пульт восстановления» (что посмотреть первым)

Все сервисы, Kafka-режим (порты: order 8080, payment 8081, inventory
8082, notification 8083, audit 8084):

| Что | Где | Ответ на вопрос |
|---|---|---|
| `GET /internal/recovery` | любой сервис | Жив ли процесс (startedAt/uptimeSeconds), сколько в каждом DLT, состояние outbox (order-service) |
| `GET /internal/outbox/status` | order-service | Сколько PENDING/FAILED записей, когда был последний publish, paused ли relay |
| `GET /internal/outbox/records` | order-service | Какие именно записи необработаны (id, тип, retry_count, превью payload) |
| `GET /internal/dlq/{dltTopic}` | любой сервис | Содержимое DLT (event_id, причина, source_topic) |
| `GET /internal/dlq/metrics` | любой сервис | Sizing/error-rate/replay-счётчики |
| `GET /actuator/metrics` | любой сервис | Метрики (§2) |

Метрики (префикс `mq.`):

- `mq.consumer.lag{service,topic,partition}` — сколько **незакоммичено**
  (не обработано и не доставлено с гарантией).
- `mq.consumer.active{service}` — сколько живых consumer'ов в группе.
- `mq.consumer.error.rate{service}` / `mq.consumer.errors` — поток ошибок.
- `mq.dlq.size{topic}` / `mq.dlq.events{topic,reason}` — DLT.
- `mq.recovery.uptime.seconds` / `mq.recovery.starts` — процесс.
- `mq.outbox.pending` / `mq.outbox.failed` / `mq.outbox.last.publish.seconds`
  / `mq.outbox.publish.failures` / `mq.outbox.replay.*` — outbox
  (order-service).

## 2. Ситуация 1: растёт lag

**Сигнал:** `mq.consumer.lag` > 0 и растёт; бизнес-эффекты запаздывают.

1. **Не «лечите» сбросом offset'ов и не перезапускайте consumer'ов
   вслепую.** Lag — это очередь работы, а не сбой.
2. Посмотрите `mq.consumer.active`:
   - `0` — процесс(ы) consumer'а мертвы/не запущены → перезапустите
     процесс(§6). Consumer продолжит с закоммиченного offset — без
     потерь (этап 5, ручной коммит).
   - > 0, но lag растёт — consumer'а медленнее, чем поток событий:
     - `mq.consumer.error.rate` > 0 → ошибки уводятся в DLT после
       bounded retry (§3); устранив причину, replay'ньте DLT;
     - ошибок нет — реально медленная обработка (зависимости: БД,
       внешний шлюз) → либо дождитесь догона, либо поднимите
       `app.mq.consumer.kafka.concurrency` (этап 8E, backpressure:
       сообщения в Kafka копятся, а не теряются).
3. Контроль: `mq.consumer.lag` → 0, `mq.processed.messages` растёт.

## 3. Ситуация 2: DLT не пуст

**Сигнал:** `mq.dlq.size{topic}` > 0 или `GET /internal/dlq/{topic}`
показывает записи.

1. **Определите причину** (поле `reason` / `reasonCode`):
   - `RETRY_EXHAUSTED` — transient-сбой (БД, шлюз, брокер). **Главный
     кандидат на replay**: устранили причину → replay.
   - `UNEXPECTED` — баг. Задеплоили фикс → replay.
   - `INVALID_JSON` / `SCHEMA_VIOLATION` / `BUSINESS_RULE_VIOLATION` /
     `UNKNOWN_EVENT_TYPE` / `UNSUPPORTED_EVENT_VERSION` — **replay той же
     записи бесполезен** (в неё «зашито» нарушение): фикс источника
     (пересоздать событие с НОВЫМ eventId) или ручная правка payload.
   - `NON_RETRYABLE` — бизнес-отказ шлюза. Replay имеет смысл только
     после изменения данных/решения.
2. **Устраните причину** (БД запущена? шлюз жив? деплой исправления?).
3. **Replay** (§8, сценарий B). Повторный replay — безопасен
   (идемпотентность), записи из DLT **не удаляются** (append-only):
   `replayed=true` отмечает, что запись уже републиковалась.
4. Контроль: `mq.processed.messages{result=DUPLICATE}` / бизнес-состояние
   (один платёж на заказ и т.п.), lag → 0.

## 4. Ситуация 3: Kafka упала (брокер недоступен)

**Сигнал:** `mq.consumer.active=0`, ошибки publish у producer'ов,
`mq.outbox.publish.failures` растёт (order-service), `GET /internal/recovery`
показывает null в DLT-размерах.

Что происходит само (проект спроектирован так, чтобы пережить это):

- **Event-поток consumer'ов:** сообщения не теряются — они в логе
  брокера (после его возвращения) либо ещё не опубликованы
  (producer держит их в outbox/в памяти).
- **order-service (outbox, этап 7):** бизнес-транзакции НЕ ходят в
  брокер — заказы создаются, события копятся в таблице `outbox`:
  PENDING с exponential backoff; после max-retries — FAILED.
  **Ничего не теряется**: запись в таблице — событие.
- **Другие сервисы:** уходят в ошибки (bounded retry → DLT, если БД
  жива; если и БД мертва — см. §5).

Действия:

1. **Восстановите брокер** (docker compose / k8s: перезапуск подов,
   проверка disk, контрол-плана). Данные контейнера/диска не теряются.
2. **Проверьте producer'ов**: `mq.outbox.last.publish.seconds` (order)
   начал расти, `mq.outbox.publish.failures` перестал расти.
3. **Outbox order-service:**
   - PENDING-записи — relay допубликует сам (по расписанию, с учётом
     backoff). Если не хотите ждать: `POST /internal/outbox/replay`
     (без тела — все необработанные).
   - FAILED-записи — relay не трогает (это «требует внимания»):
     `POST /internal/outbox/replay {"includeFailed": true}` после
     того, как убедились, что брокер стабилен.
4. **DLT**: если во время простоя что-то упало с RETRY_EXHAUSTED
   (например, БД была мёртва, см. §5) — replay по §3.
5. Контроль: lag → 0 на всех consumer'ах, `mq.dlq.size` стабилен,
   бизнес-эффекты дошли (заказы PAID и т.п.).

**Почему нет потери и дублей:** после рестарта брокера consumer
продолжает с закоммиченного offset; события, опубликованные до падения
(acks=all — подтверждённые), уже обработаны или будут обработаны;
события из outbox идут с тем же `eventId` — идемпотентность гасит
редкие дубли (at-least-once, этап 7: «крах после публикации, до
пометки PROCESSED» → републикация → consumer-дубль no-op).

## 5. Ситуация 4: PostgreSQL упал

**Сигнал:** `GET /internal/recovery` — outbox pending/failed = null
(БД недоступна), `mq.consumer.error.rate` растёт, health сервисов —
DOWN (db).

Что происходит само:

- **order-service:** `POST /api/orders` → 5xx. Транзакция
  (заказ + outbox-запись) **катится целиком**: в БД нет ни заказа, ни
  «фантомного события без заказа» (атомарность, этап 7). Relay не
  читает таблицу — ждёт.
- **consumer'ы (payment и др.):** ошибка БД — transient
  (`DataAccessException`): bounded retry (in-memory), затем событие
  уходит **в DLT** (RETRY_EXHAUSTED) и ack'ится — партиция не
  блокируется, событие **не теряется**.

Действия:

1. **Восстановите БД** (контейнер/под; replication-переход, если есть).
   Пул соединений (Hikari) переподключится сам.
2. **Проверьте, что пришло в DLT** во время простоя:
   `GET /internal/dlq/{source}.dlt` — записи с `RETRY_EXHAUSTED`.
3. **Replay из DLT** (§8, сценарий B). Ровно один раз (маркеры
   `eventId`); повторный вызов — no-op.
4. **order-service:** новые заказы работают сразу (outbox-записи
   создаются, relay публикует). Если БД лежала долго — посмотрите
   `GET /internal/outbox/status`: PENDING/FAILED → replay по §4.3.
5. Контроль: DLT не растёт, lag → 0, бизнес-эффекты «допроцессились».

**Что делать с 5xx-ошибками клиентов (order-service):** клиент
пересоздаёт заказ (идемпотентность на стороне клиента — идемпотентный
ключ/номер; без него у клиента могут появиться дубли заказов — это
ожидаемое поведение без client-side idempotency key).

## 6. Ситуация 5: потерян контакт с брокером (короткий)

Отличие от §4: broker «мигает» (ребаланс, сеть, rolling restart),
БД жива.

- Consumer: Kafka-клиент сам переустанавливает соединение;
  `max.poll.interval` и `session.timeout` защищают от «зависшего»
  члена группы; после rebalance чтение продолжается с закоммиченного
  offset. Возможна **краткая повторная доставка** (rebalance) —
  гасится идемпотентностью.
- Producer: publish с `acks=all` + idempotent producer — либо
  подтверждается, либо исключение; outbox/бизнес не теряют события.
- Действия: наблюдение. Если lag ушёл в 0 и ошибок нет — ничего не
  делали. Если DLT пополнился — §3.

## 7. Рестарт процессов (плановый)

- **Consumer-сервис** (payment/inventory/notification/audit):
  остановите → события копятся в Kafka (lag растёт, потерь нет) →
  запустите → обработка продолжается с закоммиченного offset.
  Порядок внутри партиции сохраняется (ключ = orderId).
- **order-service (producer):** остановите → новые заказы падают
  (5xx) либо, если БД жива, заказы создаются, а события копятся в
  outbox (PENDING) → запустите → relay допубликует накопленное.
- Контроль после каждого: `GET /internal/recovery` (uptime обнулился),
  lag → 0.

## 8. Безопасный replay: общий порядок

### A. Replay из DLT (любой сервис, Kafka-режим)

```bash
# 1) Что накопилось и почему:
curl -s localhost:8081/internal/dlq/orders.events.dlt | jq '.records[] | {eventId, reason}'

# 2) Устранили причину (БД/шлюз/деплой)?

# 3) Точечный replay (рекомендуется — «сurgical», только выбранные eventId):
curl -s -X POST localhost:8081/internal/dlq/orders.events.dlt/replay \
  -H 'Content-Type: application/json' \
  -d '{"eventIds": ["<uuid-1>", "<uuid-2>"]}'

# 4) Или replay всего DLT (когда DLT маленький и все записи «лечатся»):
curl -s -X POST localhost:8081/internal/dlq/orders.events.dlt/replay \
  -H 'Content-Type: application/json' -d '{"eventIds": []}'

# 5) Контроль: бизнес-состояние + mq.processed.messages{result=DUPLICATE}
#    (повторные) и отсутствие новых падений в DLT.
```

Правила:
- replay **перепубликует в исходный топик** с исходным key, value и
  заголовками — `eventId` не меняется;
- DLT **append-only**: записи не удаляются, поле `replayed` отмечает
  републикацию; повторный replay безопасен (idempotent);
- записи с причинами «данные неверны» (§3) replay'ить бесполезно —
  лечите источник.

### B. Replay из outbox (order-service)

```bash
# 1) Что накопилось:
curl -s localhost:8080/internal/outbox/status | jq .
curl -s localhost:8080/internal/outbox/records | jq '.[] | {id, eventType, status, retryCount}'

# 2) Поставить relay на паузу, если хотите управлять процессом явно
#    (опционально; relay и replayer могут работать параллельно):
curl -s -X POST localhost:8080/internal/outbox/relay/pause

# 3) Replay:
#    все PENDING (безопасно по умолчанию):
curl -s -X POST localhost:8080/internal/outbox/replay \
  -H 'Content-Type: application/json' -d '{}'
#    включая FAILED (явное подтверждение оператора):
curl -s -X POST localhost:8080/internal/outbox/replay \
  -H 'Content-Type: application/json' -d '{"includeFailed": true}'
#    точечный, по id записей (из /records):
curl -s -X POST localhost:8080/internal/outbox/replay \
  -H 'Content-Type: application/json' -d '{"ids": [42, 43]}'

# 4) Снять паузу:
curl -s -X DELETE localhost:8080/internal/outbox/relay/pause

# 5) Контроль: status -> pending/failed = 0; mq.outbox.replay.records
#    вырос; бизнес-эффекты один раз.
```

Правила:
- PENDING — replay'ится всегда (в обход backoff — это осознанное
  действие оператора); FAILED — только с `includeFailed=true`
  (защита от «всё подряд»: FAILED может означать неисправимый payload);
- `eventId` в payload **не меняется** → consumer идемпотентен →
  повторный replay после успеха — no-op (записи PROCESSED пропускаются,
  `requested=0`);
- гонка relay/replayer: одна PENDING-запись может быть опубликована
  двумя участниками (at-least-once) — дубль гасит маркер consumer'а;
- запись никогда не удаляется; при сбое публикации PENDING возвращается
  в retry-цикл relay'а (backoff), FAILED остаётся FAILED.

## 9. Чего НЕ делать

- Не сбрасывать offset'ы consumer group (`--to-earliest` и т.п.)
  «для порядка» — это гарантированный flood дублей (даже идемпотентных)
  и потеря порядка обработки;
- не менять `eventId` при ручной пересылке событий — сломается
  идемпотентность (дубль станет «новым» событием);
- не удалять записи DLT/outbox «после replay» — это аудиторский след
  (append-only);
- не replay'ить DLT-записи с причинами «данные неверны» без фикса —
  они упадут туда же;
- не держать брокер/БД мёртвыми «вечно» без плана: PENDING outbox
  станет FAILED (это не потеря, но требует ручного replay), а DLT
  продолжит расти.

## 10. Чек-лист «всё восстановилось»

- [ ] `GET /internal/recovery` — uptime растёт, null'ов в DLT-размерах нет;
- [ ] `mq.consumer.lag` = 0 на всех сервисах;
- [ ] `mq.consumer.active` = ожидаемое число consumer'ов;
- [ ] `mq.dlq.size` стабилен (новые записи не появляются);
- [ ] order-service: `GET /internal/outbox/status` — pending=0, failed=0,
      `lastPublishAt` свежий;
- [ ] бизнес-инварианты: на заказ — один платёж, на событие — один
      маркер `eventId`, PaymentCompleted один раз (сравни с `processed_*`).
