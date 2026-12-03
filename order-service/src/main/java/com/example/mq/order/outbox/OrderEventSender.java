package com.example.mq.order.outbox;

import com.example.mq.common.OrderCancelledEvent;
import com.example.mq.common.OrderCreatedEvent;
import com.example.mq.common.OrderPaidEvent;

/**
 * Этап 7 (transactional outbox): порт «опубликовать событие в брокере».
 *
 * <p>Важное отличие от {@link com.example.mq.order.events.OrderEventPublisher}
 * (порт бизнес-кода): его единственный вызывающий — {@link OutboxRelay},
 * и только ОН ходит в брокер. Бизнес-транзакция (OrderService) публикует
 * события «в брокер» исключительно через запись в outbox — broker call
 * из бизнес-транзакции исчезает.
 *
 * <p>Реализация (Kafka-режим): {@link com.example.mq.order.events.KafkaOrderEventPublisher}
 * (topic orders.events, key = orderId, acks=all, ожидание подтверждения).
 */
public interface OrderEventSender {

    /** Бросает {@link com.example.mq.common.errors.EventPublishException},
     *  если брокер не подтвердил публикацию (relay повторит с backoff). */
    void send(OrderCreatedEvent event);

    void send(OrderPaidEvent event);

    void send(OrderCancelledEvent event);
}
