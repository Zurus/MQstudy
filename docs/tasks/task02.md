# Задача 02: Routing: direct / topic / fanout

> Блок: **База (выпуск после 14)** | Тег: `task02` | Тест: `Task02Test` | Docker: да (RabbitMQ)

## Цель

Топология обмена: три типа exchange (direct — точечные команды, topic — доменные события с паттернами, fanout — рассылка всем) + DLX-обмен. Проверяется через management API — НЕ сообщениями.

## Теория (5–10 минут)

- direct: routing key = имя (точное совпадение). Типично: «платеж по заказу X».
- topic: routing key — точки, binding-паттерн с * (одно слово) и # (ноль/больше). Типично: order.created, order.cancelled -> паттерн order.*.
- fanout: routing key игнорируется — копия всем привязанным. Типично: аудит (каждому сервису-аудиту — копия всех событий).
- DLX (dead-letter exchange) — «свалочный» exchange: туда идут сообщения, которые nack'нули/протухли/выпали из очереди. Топология DLX — часть базовой схемы, используется в задачах 6/7.

## ТЗ (что нужно сделать)

- RabbitTopology: @Bean'ы — 3 exchange'а нужных типов + DLX, очереди и bindings (в т.ч. ДВЕ очереди, привязанные к одному topic-обмену с разными паттернами: notifications.order-events).
- Имена — из RabbitConstants (контракт).

## Тест (что проверяет)

- Через RabbitMQ management API (REST): существуют exchange'ы нужных типов + DLX.
- Существуют ожидаемые очереди и bindings (включая дубликаты на topic-обмене).
- Сообщение с routing key попадает в ожидаемые очереди и НЕ в чужие (publish + get).

## Как работает тест

Testcontainers RabbitMQ. Management API: /api/exchanges, /api/queues, /api/bindings (базовый пользователь guest/guest в контейнере).

## Подсказки (спойлер)

<details>
<summary>раскрыть</summary>

- Тип exchange задаётся при создании (direct/topic/fanout/x-quorum) — проверить поле type в management API.
- Одна тема -> несколько очередей = разные «виды» событий для разных потребителей: fanout-аудит получает всё, topic-потребитель — только своё.

</details>

## Эталонное решение (сниппеты из reference/v1.0)

Полный просмотр файла эталона (ветка `main` / тег `reference/v1.0` — эталон, не изменять):

```bash
git show reference/v1.0:common/src/main/java/com/example/mq/common/rabbit/RabbitTopology.java
git show reference/v1.0:common/src/main/java/com/example/mq/common/RabbitConstants.java
```

Ключевые места:

- `common/src/main/java/com/example/mq/common/rabbit/RabbitTopology.java` — `class RabbitTopology`
- `common/src/main/java/com/example/mq/common/RabbitConstants.java` — `interface RabbitConstants`

## Самопроверка

- RabbitMQ UI: http://localhost:15672 (guest/guest) — вкладки Exchanges / Queues / Bindings.
- `rabbitmqctl list_exchanges name type`.

## Подшаг «Ваш тест»

Добавь ассерт: в fanout-обмене bindings >= 2 (копия идёт минимум в две очереди).
