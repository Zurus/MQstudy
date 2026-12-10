package com.example.mq.order.outbox;

import com.example.mq.common.OrderCancelledEvent;
import com.example.mq.common.OrderConfirmedEvent;
import com.example.mq.common.OrderCreatedEvent;
import com.example.mq.common.OrderFailedEvent;
import com.example.mq.common.OrderPaidEvent;
import org.apache.kafka.clients.producer.ProducerRecord;

/**
 * Этап 7 (transactional outbox): порт «опубликовать событие в брокере».
 *
 * <p>Важное отличие от {@link com.example.mq.order.events.OrderEventPublisher}
 * (порт бизнес-кода): его единственный вызывающий — {@link OutboxRelay},
 * и только ОН ходит в брокер. Бизнес-транзакция (OrderService) публикует
 * события «в брокер» исключительно через запись в outbox — broker call
 * из бизнес-транзакции исчезает.
 *
 * <p>Реализация (Kafka-режим):
 * {@link com.example.mq.order.events.KafkaOrderEventPublisher}
 * (topic orders.events, key = orderId, acks=all, ожидание подтверждения,
 * заголовок x-event-type — тип события, этап 8).
 */
public interface OrderEventSender {

    /** Бросает {@link com.example.mq.common.errors.EventPublishException},
     *  если брокер не подтвердил публикацию (relay повторит с backoff). */
    void send(OrderCreatedEvent event);

    void send(OrderPaidEvent event);

    /** Этап 8: инициирует компенсацию платежа в payment-service. */
    void send(OrderCancelledEvent event);

    /** Этап 8: saga упала до оплаты — функциональных потребителей нет. */
    void send(OrderFailedEvent event);

    /** Этап 8D: новый тип события (OrderConfirmed, v1). */
    void send(OrderConfirmedEvent event);

    /**
     * Этап 13 (transactional outbox): СОБРАТЬ Kafka-запись для события,
     * не отправляя её. Нужен transactional-пути relay: записи одной
     * группы (агрегата) отправляются внутри ОДНОЙ Kafka-транзакции
     * (executeInTransaction + commit/abort), а не блокирующими
     * {@code send().get()} по одной.
     *
     * @throws com.example.mq.common.errors.EventPublishException
     *         событие нельзя сериализовать (relay пометит запись FAILED —
     *         ретраями это не чинится).
     */
    default ProducerRecord<String, String> toRecord(Object event) {
        throw new UnsupportedOperationException("toRecord не поддерживается: "
                + getClass().getName());
    }
}
