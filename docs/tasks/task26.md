# Задача 26: Consumer lag

> Блок: **Продвинутый** | Тег: `task26` | Тест: `Task26Test` | Docker: да (Kafka, 2× Postgres)

## Цель

Lag в метриках: mq.consumer.lag{service} (endOffset - committedOffset по партициям, @Scheduled-сэмплинг), mq.consumer.active (участники группы). Consumer «упал» -> lag растёт; «догнал» -> 0.

## Теория (5–10 минут)

- Lag = «сколько ещё не съел»: endOffset (конец лога) - committedOffset (последний закоммиченный). lag>0 = «отстаёт» (норма при нагрузке, АЛАРМ при росте вечно).
- Сэмплинг: @Scheduled (каждые N сек) через AdminClient: describeTopics (endOffsets) + listConsumerGroupOffsets (committed). Не на каждое сообщение (дорого).
- active consumers — из describeConsumerGroups (участники группы): 0 = «все мертвы» (лаг будет расти не остановить).
- Lag — основной ИНДИКАТОР здоровья consumer'а (аларм: lag > X на Y минут).

## ТЗ (что нужно сделать)

- KafkaLagSampler: @Scheduled -> для каждой (группа, тема): lag по партициям -> gauge mq.consumer.lag; active -> gauge mq.consumer.active.

## Тест (что проверяет)

- Consumer остановлен (listener.stop) -> N записей -> lag == N; active = 0.
- Запущен -> lag -> 0, все N обработаны (без дублей).

## Как работает тест

KafkaListenerEndpointRegistry: stop()/start() контейнера. Prom.sum по mq_consumer_lag / mq_consumer_active.

## Подсказки (спойлер)

<details>
<summary>раскрыть</summary>

- Lag СЧИТАЕТ «незакоммиченное», а не «необработанное»: unacked (в обработке) тоже в lag'е (до commit'а).
- «Пик lag'а» — для backpressure (27): замерять в цикле, а не один раз.

</details>

## Эталонное решение (сниппеты из reference/v1.0)

Полный просмотр файла эталона (ветка `main` / тег `reference/v1.0` — эталон, не изменять):

```bash
git show reference/v1.0:common/src/main/java/com/example/mq/common/metrics/KafkaLagSampler.java
```

Ключевые места:

- `common/src/main/java/com/example/mq/common/metrics/KafkaLagSampler.java` — `class KafkaLagSampler`

## Самопроверка

- curl /actuator/prometheus | grep mq_consumer_lag.
- kafka-consumer-groups --describe: LAG колонка.

## Подшаг «Ваш тест»

Добавь ассерт: пиковый lag >= N (все N записей «скопились», пока consumer мёртв).
