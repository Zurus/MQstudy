package com.example.mq.order.events;

import com.example.mq.common.OrderCancelledEvent;
import com.example.mq.common.OrderCreatedEvent;
import com.example.mq.common.OrderPaidEvent;

/**
 * Порт публикации событий заказа (этап 5).
 *
 * <p>OrderService зависит от интерфейса, а не от транспорта. Реализации:
 * <ul>
 *   <li>{@link RabbitOrderEventPublisher} — RabbitMQ (этапы 3-4):
 *       direct (payment) + topic (inventory/notification) + fanout (audit);</li>
 *   <li>{@link KafkaOrderEventPublisher} — Kafka (этап 5):
 *       topic orders.events, key = orderId.</li>
 * </ul>
 * Какая реализация активна — решает конфигурация
 * ({@code app.rabbitmq.enabled} / {@code app.kafka.enabled}):
 * одновременно включаются ровно один транспорт.
 */
public interface OrderEventPublisher {

    void publishOrderCreated(OrderCreatedEvent event);

    void publishOrderPaid(OrderPaidEvent event);

    void publishOrderCancelled(OrderCancelledEvent event);
}
