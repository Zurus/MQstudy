package com.example.mq.order.events;

import com.example.mq.common.OrderCancelledEvent;
import com.example.mq.common.OrderConfirmedEvent;
import com.example.mq.common.OrderCreatedEvent;
import com.example.mq.common.OrderFailedEvent;
import com.example.mq.common.OrderPaidEvent;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Primary;
import org.springframework.stereotype.Component;

/**
 * ЗАГЛУШКА (ветка learn, P3): RabbitMQ-публикатор событий заказа вырезан —
 * реализуется в задачах 01–09 (RabbitMQ).
 *
 * <p>Эталон (тег reference/v1.0):
 * <pre>git show reference/v1.0:order-service/src/main/java/com/example/mq/order/events/RabbitOrderEventPublisher.java</pre>
 *
 * <p>Как работало: публикация через {@code ConfirmingPublisher}
 * (publisher confirms, задача 08) в общий TOPIC exchange orders.exchange
 * (routing key = тип события: payment.order-created -> direct exchange для
 * payment, inventory/notification — topic-биндинги) + копия в FANOUT
 * orders.fanout для audit (задача 04).
 *
 * <p>В Kafka-режиме (профиль kafka) активен OutboxOrderEventPublisher /
 * KafkaOrderEventPublisher — он не тронут до P4.
 */
@Component
@Primary
@ConditionalOnProperty(prefix = "app.rabbitmq", name = "enabled", havingValue = "true", matchIfMissing = true)
public class RabbitOrderEventPublisher implements OrderEventPublisher {

    @Override
    public void publishOrderCreated(OrderCreatedEvent event) {
        throw new UnsupportedOperationException(
                "задача 01: опубликовать OrderCreated в RabbitMQ (TOPIC exchange + копия в FANOUT для audit)");
    }

    @Override
    public void publishOrderPaid(OrderPaidEvent event) {
        throw new UnsupportedOperationException(
                "задача 04: опубликовать OrderPaid в RabbitMQ");
    }

    @Override
    public void publishOrderCancelled(OrderCancelledEvent event) {
        throw new UnsupportedOperationException(
                "задача 20 (saga, Kafka-режим): опубликовать OrderCancelled (компенсация платежа)");
    }

    @Override
    public void publishOrderFailed(OrderFailedEvent event) {
        throw new UnsupportedOperationException(
                "задача 20 (saga, Kafka-режим): опубликовать OrderFailed (saga упала до оплаты)");
    }

    @Override
    public void publishOrderConfirmed(OrderConfirmedEvent event) {
        throw new UnsupportedOperationException(
                "задача 19 (saga, Kafka-режим): опубликовать OrderConfirmed (saga happy path завершена)");
    }
}
