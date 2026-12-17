# Задача 04: Manual ACK

> Блок: **База (выпуск после 14)** | Тег: `task04` | Тест: `Task04Test` | Docker: да (RabbitMQ, Postgres)

## Цель

Перевести consumer с auto-ack на manual ack: подтверждение (basicAck) ТОЛЬКО после успешной обработки, nack/requeue при сбое. Сообщение не потеряется при паде процесса и не будет «потеряно» при ошибке.

## Теория (5–10 минут)

- auto-ack: broker снимает сообщение с очереди сразу после доставки — упал consumer до обработки = потеря (at-most-once).
- manual-ack: сообщение остаётся в broker'е (unacked) до basicAck. Upал consumer -> broker возвращает сообщение в ready (requeue) -> доставка другому consumer'у -> at-least-once.
- nack(requeue=false) -> сообщение в DLX (задача 7). nack(requeue=true) -> в конец очереди (риск: тот же consumer сразу возьмёт снова).
- Три «жизненных» состояния сообщения: ready (ждёт), unacked (доставлено, ждёт ack), dead (в DLQ).

## ТЗ (что нужно сделать)

- payment-service: acknowledge-mode: manual (конфиг уже есть) + @RabbitListener с Channel в сигнатуре: basicAck ТОЛЬКО после commit'а бизнес-транзакции.
- При сбое обработки: nack с requeue (или requeue=false -> DLQ, если задача 6/7 готовы).

## Тест (что проверяет)

- (a) transient-сбой (simulator fail-all): сообщение не ack'нуто -> redelivery (delivery count / requeue виден через management API);
- (b) остановка consumer'а ДО ack: сообщение возвращается в ready и доставлено после рестарта — без потери и без преждевременного ack.

## Как работает тест

Simulator-хуки payment-service (/internal/simulator/fail-all) + управление listener'ом (KafkaListenerEndpointRegistry аналог — RabbitListenerContainerRegistry). Delivery count читается из заголовка x-delivery-count.

## Подсказки (спойлер)

<details>
<summary>раскрыть</summary>

- Ack ПОСЛЕ commit'а транзакции, не до! Иначе: «ackнули, а БД откатилась» = потеря.
- Redelivery — это НОРМА (at-least-once), а не дубль. Дублем станет, если обработал дважды — это задача 15.
- prefetch (задача 5) ограничивает количество unacked — иначе один consumer затащит всё.

</details>

## Эталонное решение (сниппеты из reference/v1.0)

Полный просмотр файла эталона (ветка `main` / тег `reference/v1.0` — эталон, не изменять):

```bash
git show reference/v1.0:payment-service/src/main/java/com/example/mq/payment/events/OrderCreatedListener.java
git show reference/v1.0:payment-service/src/main/resources/application.yml
```

Ключевые места:

- `payment-service/src/main/java/com/example/mq/payment/events/OrderCreatedListener.java` — `basicAck`
- `payment-service/src/main/resources/application.yml` — `acknowledge-mode`

## Самопроверка

- RabbitMQ UI: вкладка Queues — колонки ready/unacked; во время обработки unacked > 0.
- Заголовок x-delivery-count в сообщении при redelivery (UI: Get messages).

## Подшаг «Ваш тест»

Добавь ассерт: после redelivery платёж создан ровно 1 раз (x-delivery-count >= 2, но paymentCount = 1 — пока «везёт», идемпотентность — в 15).
