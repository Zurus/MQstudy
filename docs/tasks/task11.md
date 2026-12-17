# Задача 11: Партиции и key

> Блок: **База (выпуск после 14)** | Тег: `task11` | Тест: `Task11Test` | Docker: да (Kafka, Postgres)

## Цель

Тема с 3 партициями; key=orderId -> распределение записей между партициями, НО все события одного заказа — в одной и той же партиции (порядок per-order).

## Теория (5–10 минут)

- Партиция — единица параллельности: записи в РАЗНЫХ партициях обрабатываются параллельно (разные consumer'ы), в ОДНОЙ — строго по порядку.
- partitioner: key != null -> murmur2(key) % N — ДЕТЕРМИНИРОВАННО: один key всегда в одной партиции (пока N не меняется).
- Почему key=orderId, а не eventId: «оплата заказа» должна быть ПОСЛЕ «создания заказа» — только одинаковый key гарантирует это (одна партиция + порядок).
- Больше партиций = больше параллелизма, НО: больше overhead rebalance, порядок per-key сохраняется, per-topic — нет (задача 33 — почему не бесконечно).

## ТЗ (что нужно сделать)

- KafkaConfig: NewTopic orders.events с 3 партициями (KafkaAdmin создаёт при старте).
- publisher: key=orderId.

## Тест (что проверяет)

- Тема имеет 3 партиции (Admin describeTopics).
- >= 5 заказов с разными key -> записи распределены между партициями.
- Все события одного orderId — в ОДНОЙ партиции (порядок per-order).

## Как работает тест

AdminClient: describeTopics (партиции), consume записей и смотрим partition каждой ConsumerRecord.

## Подсказки (спойлер)

<details>
<summary>раскрыть</summary>

- «Распределены между партициями» — статистически (5 key'ев на 3 партиции) — ассерт: >= 2 партиции занято.
- Если key=null — round-robin по партициям: для «важного» потока key ОБЯЗАТЕЛЕН.

</details>

## Эталонное решение (сниппеты из reference/v1.0)

Полный просмотр файла эталона (ветка `main` / тег `reference/v1.0` — эталон, не изменять):

```bash
git show reference/v1.0:order-service/src/main/java/com/example/mq/order/events/KafkaConfig.java
```

Ключевые места:

- `order-service/src/main/java/com/example/mq/order/events/KafkaConfig.java` — `NewTopic`

## Самопроверка

- `kafka-topics --describe --topic orders.events` — 3 партиции, ISR.
- kafka-console-consumer с print.key: все записи с одним key — с одной партиции.

## Подшаг «Ваш тест»

Добавь ассерт: после публикации двух событий одного заказа (created+cancelled) обе записи в одной партиции.
