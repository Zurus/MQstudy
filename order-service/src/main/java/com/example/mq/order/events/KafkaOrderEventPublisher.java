package com.example.mq.order.events;

import com.example.mq.common.OrderCancelledEvent;
import com.example.mq.common.OrderConfirmedEvent;
import com.example.mq.common.OrderCreatedEvent;
import com.example.mq.common.OrderFailedEvent;
import com.example.mq.common.OrderPaidEvent;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

/**
 * ЗАГЛУШКА (ветка learn, P4): Kafka-публикатор order-service вырезан —
 * вернётся в задаче 10 (первое Kafka-сообщение orders.events).
 *
 * <p>Эталон (тег reference/v1.0):
 * <pre>git show reference/v1.0:order-service/src/main/java/com/example/mq/order/events/KafkaOrderEventPublisher.java</pre>
 *
 * <p>Было в эталоне: реализация порта {@link com.example.mq.order.outbox.OrderEventSender}
 * (единственный, кто ходит в брокер в Kafka-режиме; его вызывают OutboxRelay
 * (задача 17, P5) и OutboxReplayer (задача 28, P5)): topic orders.events,
 * key = orderId (порядок по заказу, задача 11), заголовок x-event-type,
 * acks=all + ожидание подтверждения (EventPublishException при отказе —
 * relay повторит с backoff), метрика mq.producer.messages.sent (задача 24).
 *
 * <p>Bean'ы producer-инфраструктуры (KafkaTemplate/ProducerFactory/
 * ProducerMetrics) — в {@link KafkaConfig}; класс пока не зависит от них,
 * любой send бросает UnsupportedOperationException.
 */
@Component
@ConditionalOnProperty(prefix = "app.kafka", name = "enabled", havingValue = "true")
public class KafkaOrderEventPublisher implements com.example.mq.order.outbox.OrderEventSender {

    @Override
    public void send(OrderCreatedEvent event) {
        throw new UnsupportedOperationException(
                "задача 10: публикация OrderCreated в orders.events (key=orderId, acks=all)");
    }

    @Override
    public void send(OrderPaidEvent event) {
        throw new UnsupportedOperationException(
                "задача 10: публикация OrderPaid в orders.events (key=orderId, acks=all)");
    }

    /** Этап 8: инициирует компенсацию платежа в payment-service. */
    @Override
    public void send(OrderCancelledEvent event) {
        throw new UnsupportedOperationException(
                "задача 10: публикация OrderCancelled в orders.events (key=orderId, acks=all)");
    }

    /** Этап 8: saga упала до оплаты — функциональных потребителей нет. */
    @Override
    public void send(OrderFailedEvent event) {
        throw new UnsupportedOperationException(
                "задача 10: публикация OrderFailed в orders.events (key=orderId, acks=all)");
    }

    /** Этап 8D: новый тип события (OrderConfirmed, v1). */
    @Override
    public void send(OrderConfirmedEvent event) {
        throw new UnsupportedOperationException(
                "задача 10: публикация OrderConfirmed в orders.events (key=orderId, acks=all)");
    }

    /** Этап 13 (transactional outbox): собрать Kafka-запись без отправки. */
    @Override
    public ProducerRecord<String, String> toRecord(Object event) {
        throw new UnsupportedOperationException(
                "задача 30: toRecord — сборка записи для transactional-пути relay");
    }
}
