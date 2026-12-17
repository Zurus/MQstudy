# Задача 35: Security: TLS + Fault Tolerance (RF=3, quorum)

> Блок: **Брокеры и экосистема** | Тег: `task35` | Тест: `Task35Test` | Docker: да (Testcontainers: 3-нодовые кластеры)

## Цель

TLS (SASL_SSL/AMQPS: с сертификатом OK, без — refused) + отказоустойчивость: Kafka RF=3/minISR=2 (kill 1 -> без потерь, kill 2 -> NotEnoughReplicas), RabbitMQ quorum queue (replicas=3, подтверждённые переживают stop ноды, нода догоняет).

## Теория (5–10 минут)

- TLS: SASL_SSL (Kafka) / AMQPS (Rabbit) — «канал зашифрован». Сертификат (client) — «я не подделка». Без сертификата — refused (аноним запрещён).
- RF (replication factor) = 3: 3 копии темы (по 3 брокера). min.insync.replicas=2: «минимум 2 копии в ISR» (иначе acks=all не подтвердит).
- ISR (In-Sync Replicas): «актуальные» реплики. kill 1 (ISR=2) -> acks=all всё равно подтверждает (2 в ISR). kill 2 (ISR=1 < minISR=2) -> NotEnoughReplicasException (producer отказывается).
- RabbitMQ quorum queue: «мажоритарная» очередь (replicas=3). Publisher confirm = «мажоритет подтвердил» (2 из 3). Stop 1 ноды (мажоритет = 2) -> подтверждённые переживают. Нода «догоняет» из журнала (Raft).
- Почему 3: мажоритет = 2. 2 ноды — «нет мажоритета при 1 down» (2/2 = 1). 3 — «1 down» всё ещё «мажоритет».

## ТЗ (что нужно сделать)

- TlsKit: self-signed CA, SAN, p12 (test-инфраструктура, ОСТАВИТЬ).
- SecureKafkaCluster: 3 брокера, SASL_SSL на 3 listener'ах, stop/start.
- SecureRabbitCluster: 3 нода, AMQPS, quorum-очереди.
- RabbitQuorumDemo: quorum queue, publisher confirms.
- Compose-профиль security (ручная лаборатория).

## Тест (что проверяет)

- (a) SASL_SSL/AMQPS: подключение с сертификатом работает, без — refused.
- (b) acks=all, RF=3, minISR=2: kill 1 брокера -> 20 событий без потерь (ISR=2), kill 2 -> NotEnoughReplicasException, restore -> OK.
- (c) quorum queue: publisher confirms = majority commit, подтверждённые сообщения переживают остановку ноды, нода догоняет из журнала.

## Как работает тест

security-lab (test): KafkaSecurityIntegrationTest (RF=3: 1 down -> OK, 2 down -> NotEnoughReplicas), RabbitQuorumIntegrationTest (replicas=3, stop ноды, догон).

## Подсказки (спойлер)

<details>
<summary>раскрыть</summary>

- RF=3 — «3 копии». НЕ «3 партиции» (партиция — другое: 11). RF — РЕПЛИКИ (отказы), партиция — ПАРАЛЛЕЛИЗМ (нагрузка).
- NotEnoughReplicas — producer ОТКАЗЫВАЕТ (не «потерял»). Это ЗАЩИТА: «не опубликую, если не будет N копий».
- Quorum queue — «RabbitMQ-версия» RF: «мажоритарное» подтверждение (Raft).

</details>

## Эталонное решение (сниппеты из reference/v1.0)

Полный просмотр файла эталона (ветка `main` / тег `reference/v1.0` — эталон, не изменять):

```bash
git show reference/v1.0:security-lab/src/test/java/com/example/mq/securitylab/lab/kafka/SecureKafkaCluster.java
git show reference/v1.0:security-lab/src/test/java/com/example/mq/securitylab/lab/rabbit/SecureRabbitCluster.java
git show reference/v1.0:security-lab/src/test/java/com/example/mq/securitylab/lab/certs/TlsKit.java
```

Ключевые места:

- `security-lab/src/test/java/com/example/mq/securitylab/lab/kafka/SecureKafkaCluster.java` — `class SecureKafkaCluster`
- `security-lab/src/test/java/com/example/mq/securitylab/lab/rabbit/SecureRabbitCluster.java` — `class SecureRabbitCluster`
- `security-lab/src/test/java/com/example/mq/securitylab/lab/certs/TlsKit.java` — `class TlsKit`

## Самопроверка

- kafka: ISR (describe) — 3 -> 2 (1 down) -> 1 (2 down).
- rabbitmqctl: quorum queue (state, followers).
- Логи: NotEnoughReplicasException (2 down).

> ⚠️ Testcontainers (3-нодовые кластеры) — ТЯЖЕЛО. Альтернатива: docker compose --profile security (ручная лаборатория).

## Подшаг «Ваш тест»

Добавь ассерт: после restore (3 up) ISR == 3 (все 3 реплики синхронизированы).
