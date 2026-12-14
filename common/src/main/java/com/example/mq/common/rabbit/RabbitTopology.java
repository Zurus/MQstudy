package com.example.mq.common.rabbit;

/**
 * ЗАГЛУШКА (ветка learn, P3): RabbitMQ-топология вырезана —
 * реализуется в задаче 01 (RabbitFirstMessage).
 *
 * <p>Эталон (тег reference/v1.0):
 * <pre>git show reference/v1.0:common/src/main/java/com/example/mq/common/rabbit/RabbitTopology.java</pre>
 *
 * <p>Что должно появиться (задача 01):
 * <ul>
 *   <li>exchange'и трёх типов: {@code orders.direct} (DIRECT),
 *       {@code orders.fanout} (FANOUT), {@code orders.exchange} (TOPIC);</li>
 *   <li>очереди: payments.order-created, inventory.order-created,
 *       notifications.order-created, audit.events, payment-completed,
 *       order-paid, retry-очереди и orders.dlq (DLQ + dead-letter exchange);</li>
 *   <li>bindings и x-dead-letter-аргументы / TTL retry-очередей.</li>
 * </ul>
 *
 * <p>Имена всех объектов — в {@link com.example.mq.common.RabbitConstants}
 * (контракт — не менять). Сервисы импортируют этот класс из своих RabbitConfig.
 */
public class RabbitTopology {
}
