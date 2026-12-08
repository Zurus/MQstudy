# Post-mortem (учебный): «Рост lag, падение инстанса и poison message в payment-service»

> Заполненный пример для финального инцидента ЭТАПА 10. Сценарий
> воспроизводится: `./scripts/incident.sh` (оператор) и
> `FinalIncidentIntegrationTest` (тесты). Тон — blameless.

| | |
|---|---|
| Инцидент | payment-service перестал успевать: рост lag, падение инстанса B, poison message в orders.events |
| Дата и время | учебное окно, ~15 минут (N=300, SLOW_MS=500) |
| Сервисы | order-service, payment-service (2 инстанса, consumer group `payments-group`), Kafka, PostgreSQL |
| Обнаружил | оператор по метрике `mq.consumer.lag` (растёт), подтвердил по `mq.consumer.process.time` и `mq.consumer.errors` |
| Устранил | снятие искусственного замедления шлюза; poison ушёл в DLT (bounded retry); рестарт инстанса B |

## 1. Что произошло (таймлайн)

```
t+00   Большой поток: 300 заказов. Все COMPLETED, lag=0 — норма.
t+02   Платёжный шлюз стал отвечать 500 мс вместо ~50 мс
       (в учебном сценарии — POST /internal/simulator/slowdown?ms=500).
t+03   Поток 100 заказов. mq.consumer.lag начинает РАСТИ (10, 40, 90...).
       Оператор видит алерт «lag > 100».
t+05   Инстанс B payment-service падает (kill). Rebalance consumer group:
       2 -> 1. Инстанс A забирает его партиции.
t+06   Создано 50 заказов (B мёртв). A обрабатывает всё: lag сгорает к 0.
t+08   Инстанс B перезапущен. Второй rebalance: 1 -> 2.
       Часть in-flight сообщений доставлена повторно (at-least-once).
t+09   Шлюз «вылечен» (DELETE /internal/simulator/slowdown).
       Backlog сгорает: lag=0, все заказы волн 1-3 COMPLETED.
t+10   В orders.events попадает poison (не-JSON, x-event-type=OrderCreated).
       Bounded retry исчерпан: запись уходит в orders.events.dlt
       (reason INVALID_JSON). Остальные ключи/партиции — работают.
t+12   Дубликаты (шаг t+08) залогированы: 'DUPLICATE OrderCreated ...
       skipping'. Платежей по ним НЕТ (unique(order_id)).
t+15   lag=0, DLT=1 (poison), /internal/recovery: outbox.pending=0,
       saga.pending=0. Инцидент закрыт.
```

## 2. Как мы об этом узнали (обнаружение)

- Метрики: `mq.consumer.lag` (gauge, растёт при отставании consumer'а),
  `mq.consumer.process.time` (ср. время обработки растёт с 50 мс до 500 мс),
  `mq.consumer.errors` / `mq.consumer.error.rate` (poison),
  `mq.dlq.events{dltTopic=orders.events.dlt, reason=INVALID_JSON}`.
- Логи: `POISON message ... INVALID_JSON`, `DUPLICATE OrderCreated
  (eventId=...) already processed — skipping`, Kafka: `rebalance`.
- MTTD: ~2-3 минуты (в учебном сценарии оператор «у алерта»).

## 3. Что пошло не так (симптомы и влияние)

- 150 заказов (волны 2-3) задержаны на ~7 минут (оплата позже, чем usual).
- 1 poison-запись в DLT (заказ не оплачен — требует ручного разбора).
- **Чего НЕ случилось** (главный результат):
  - ни одно событие не потеряно (backlog в Kafka, at-least-once + ack);
  - ни одного двойного платежа (идемпотентность: unique(order_id) + маркеры eventId);
  - поток не заблокирован poison'ом (DLT + другие партиции работают);
  - деньги не потеряны: все «здоровые» заказы — payment COMPLETED.

## 4. Почему произошло (корневые причины)

- Прямая причина: шлюз платёжного провайдера замедлился в 10 раз.
  Throughput consumer'ов упал (2 x 4 потока / 500 мс ≈ 16 опл./с против
  400 опл./с потока) — backlog неизбежен.
- Системные причины (5 why):
  1. Почему consumer не успевает? У шлюза нет timeout/breaker — 500 мс
     «честно» отрабатывает.
  2. Почему падение B не остановило поток? Не остановило — consumer group:
     rebalance, A забрал партиции (спроектировано).
  3. Почему повторные доставки не создали дублей? Идемпотентные маркеры
     (этап 6) + unique(order_id) — спроектировано.
  4. Почему poison не заблокировал партицию? Bounded retry (3) + DLT:
     «яда» уводят, ack, хвост партиции продолжает (спроектировано).
- Что сработало как надо: Kafka как буфер (backlog не потерялся),
  rebalance, идемпотентность, DLT, метрики (инцидент был ВИДЕН).

## 5. Как мы это чинили (модификации)

1. Мгновенно: `DELETE /internal/simulator/slowdown` на обоих инстансах —
   «вылечили» шлюз; backlog сгорает сам (lag 90 -> 0).
2. Инстанс B: перезапуск; второй rebalance; догнал (lag=0).
3. Poison: запись в `orders.events.dlt` (reason INVALID_JSON) — разбор:
   это «чужой» publish с битым телом; replay НЕ нужен (повтор битого тела
   ничего не даст). Если бы это был transient-сбой (RETRY_EXHAUSTED) —
   точечный replay по eventIds (`POST /internal/dlq/{topic}/replay`).
4. Проверка: count COMPLETED = числу «здоровых» созданных; `lag=0`;
   `unique(order_id)` — ни одного платежа дважды.

## 6. Как предотвратим (action items)

| # | Действие | Владелец | Срок | Статус |
|---|----------|----------|------|--------|
| 1 | Алерт: `mq.consumer.lag > 100` в течение 5 мин | SRE | этап 10 | done (метрика на месте, порог — в runbook) |
| 2 | Алерт: рост `mq.dlq.events` (любой reason) | SRE | этап 10 | done |
| 3 | Timeout + circuit breaker на платёжный шлюз | payment | бэклог | open |
| 4 | Runbook: «lag растёт» → чек-лист (шаги 1-5 ниже) | SRE | этап 10 | done (README «Этап 10») |
| 5 | Ограничение размера волны заказов (rate limit) | order | бэклог | open |

## 7. Метрики инцидента (что смотрели)

| Метрика | До | Пик | После | Что значит |
|---|---|---|---|---|
| mq.consumer.lag | 0 | ~90 | 0 | backlog копился и сгорел |
| mq.consumer.process.time (ср.) | 0.05 c | 0.5 c | 0.05 c | шлюз замедлился/выздоровел |
| mq.consumer.errors | 0 | 1+ | 1+ | poison учтён |
| mq.dlq.events{orders.events.dlt} | 0 | 1 | 1 | ровно 1 poison, без цикла повторов |
| mq.consumer.active (group) | 2 | 1 | 2 | B пал и вернулся (rebalance) |
| payments COMPLETED | 0 | ... | N | деньги не потеряны |

Prometheus: `mq_saga_compensations_total{phase="initiated"|"completed",reason=...}`
— «висящие» компенсации = initiated − completed (компонент `saga` в
`GET /internal/recovery`).

## 8. Выводы

Система показала проектируемую устойчивость: буфер (Kafka) принял пиковую
нагрузку, consumer group пережил смерть реплики, идемпотентность погасила
повторные доставки, DLT изолировал «яд». Единственное реальное
уязвимое место — внешний шлюз без timeout/breaker (action #3): при его
деградации система КОПИТ backlog (правильно), но не ОГРАНИЧИТ его рост
(потенциально — память/задержка). Обнаружение сработало по метрикам
за 2-3 минуты.
