# Задача 34: Security: Auth (SASL/ACL + vhost/permissions)

> Блок: **Брокеры и экосистема** | Тег: `task34` | Тест: `Task34Test` | Docker: да (Testcontainers: 3-нодовый KRaft + JAAS PLAIN; 3× RabbitMQ)

## Цель

Авторизация: Kafka SASL/PLAIN (per-service ACL: «своя» тема OK, «чужая» — refused) + RabbitMQ vhost + минимальные permissions (guest->refused, cross-vhost -> refused, без read -> refused). Интрузер — не проходит.

## Теория (5–10 минут)

- SASL/PLAIN: аутентификация (КТО ТЫ). ACL: авторизация (ЧТО МОЖЕШЬ). Per-service: у каждого сервиса СВОЙ пользователь + СВОИ ACL (своя тема).
- Kafka ACL: describe/create/alter/delete на (topic, group, cluster). TopicAuthorizationException — «нет права» (не «не знает»).
- RabbitMQ vhost + permissions: vhost = «изоляция» (каждый сервис — свой vhost); permissions = configure/write/read (regex по очередям). cross-vhost — «чужая» очередь — не видна.
- guest/guest — ЗАПРЕЩЁН в проде (аноним). В контейнере — разрешён (локально), в security-кластере — выключен.
- Почему НЕ «один общий пользователь»: «утёк ключ» = «умерла вся система». Per-service = «утёк один» = «поменяли один».

## ТЗ (что нужно сделать)

- KafkaSecurityDemo: SASL/PLAIN, per-service ACL, «своя»/«чужая» тема.
- RabbitSecurityDemo: vhost + permissions, guest->refused, cross-vhost.
- SecurityConstants: пароли, темы, порты (контракт, ОСТАВИТЬ).
- Infra: docker-compose (профиль security: 3× kafka-secure, 3× rabbitmq-secure), init-kafka.sh/init-rabbit.sh, certs.
- Test-инфраструктура: SecureKafkaCluster/SecureRabbitCluster (Testcontainers), TlsKit.

## Тест (что проверяет)

- Kafka: интрузер publish/read -> TopicAuthorizationException; producer сервиса -> своя тема OK (5 записей), чужая -> refused; consumer: своя тема + commitSync OK, чужая группа -> ничего не читает.
- Rabbit (AMQPS, vhost): guest/guest -> ACCESS_REFUSED, cross-vhost запись -> refused, producer без read permission -> refused.

## Как работает тест

security-lab (test): KafkaSecurityIntegrationTest, RabbitSecurityIntegrationTest. SecureKafkaCluster (3-нодовый KRaft + JAAS), SecureRabbitCluster (3 нода, AMQPS).

## Подсказки (спойлер)

<details>
<summary>раскрыть</summary>

- SASL (mech) + SSL (transport) — РАЗНЫЕ вещи: SASL = «кто ты» (PLAIN = login/pass), SSL = «канал зашифрован». SASL_SSL = оба.
- ACL — по (principal, operation, resource): «user=order-service может write в orders.events». Чужая тема — другой resource.
- RabbitMQ permissions — REGEX по именам очередей: «.*» = все (не «.*» в продакшене!).

</details>

## Эталонное решение (сниппеты из reference/v1.0)

Полный просмотр файла эталона (ветка `main` / тег `reference/v1.0` — эталон, не изменять):

```bash
git show reference/v1.0:security-lab/src/main/java/com/example/mq/securitylab/lab/kafka/KafkaSecurityDemo.java
git show reference/v1.0:security-lab/src/main/java/com/example/mq/securitylab/lab/rabbit/RabbitSecurityDemo.java
git show reference/v1.0:security-lab/src/test/java/com/example/mq/securitylab/lab/kafka/SecureKafkaCluster.java
```

Ключевые места:

- `security-lab/src/main/java/com/example/mq/securitylab/lab/kafka/KafkaSecurityDemo.java` — `class KafkaSecurityDemo`
- `security-lab/src/main/java/com/example/mq/securitylab/lab/rabbit/RabbitSecurityDemo.java` — `class RabbitSecurityDemo`
- `security-lab/src/test/java/com/example/mq/securitylab/lab/kafka/SecureKafkaCluster.java` — `class SecureKafkaCluster`

## Самопроверка

- kafka-acls: list (созданные ACL).
- rabbitmqctl: list_users/list_permissions/list_vhosts.
- Логи: AccessDenied/TopicAuthorizationException.

> ⚠️ Testcontainers (3-нодовый кластер) — ТЯЖЕЛО. Альтернатива: docker compose --profile security (ручная лаборатория, самопроверка).

## Подшаг «Ваш тест»

Добавь ассерт: интрузер (без ACL) read своей темы -> 0 записей (не «ошибка», а «не читает»).
