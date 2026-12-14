package com.example.mq.order.outbox;

import com.example.mq.common.OrderCancelledEvent;
import com.example.mq.common.OrderConfirmedEvent;
import com.example.mq.common.OrderCreatedEvent;
import com.example.mq.common.OrderFailedEvent;
import com.example.mq.common.OrderPaidEvent;
import com.example.mq.order.persistence.OutboxEntryRepository;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

/**
 * ЗАГЛУШКА (ветка learn, P5): transactional outbox вырезан (задача 17).
 *
 * <p>Эталон (запись события в таблицу outbox в ту же транзакцию,
 * тег reference/v1.0):
 * <pre>
 *   git show reference/v1.0:order-service/src/main/java/com/example/mq/order/outbox/OutboxOrderEventPublisher.java
 * </pre>
 *
 * <p>Скелет сохранён: реализация порта {@link com.example.mq.order.events.OrderEventPublisher}
 * для Kafka-режима, конструктор (OutboxEntryRepository, ObjectMapper).
 * publish* — red с наводящим сообщением.
 */
@Component
@ConditionalOnProperty(prefix = "app.kafka", name = "enabled", havingValue = "true")
public class OutboxOrderEventPublisher implements com.example.mq.order.events.OrderEventPublisher {

    private final OutboxEntryRepository outbox;
    private final ObjectMapper objectMapper;

    public OutboxOrderEventPublisher(OutboxEntryRepository outbox, ObjectMapper objectMapper) {
        this.outbox = outbox;
        this.objectMapper = objectMapper;
    }

    @Override
    public void publishOrderCreated(OrderCreatedEvent event) {
        throw new UnsupportedOperationException(
                "задача 17: outbox — не публиковать событие, а записать его в таблицу outbox "
                        + "(PENDING) в ТУЮ ЖЕ транзакцию, что и бизнес-операция");
    }

    @Override
    public void publishOrderPaid(OrderPaidEvent event) {
        throw new UnsupportedOperationException(
                "задача 17: outbox — записать событие OrderPaid в таблицу outbox (PENDING) "
                        + "в той же транзакции");
    }

    @Override
    public void publishOrderCancelled(OrderCancelledEvent event) {
        throw new UnsupportedOperationException(
                "задача 17: outbox — записать событие OrderCancelled в таблицу outbox (PENDING) "
                        + "в той же транзакции");
    }

    @Override
    public void publishOrderFailed(OrderFailedEvent event) {
        throw new UnsupportedOperationException(
                "задача 17: outbox — записать событие OrderFailed в таблицу outbox (PENDING) "
                        + "в той же транзакции");
    }

    @Override
    public void publishOrderConfirmed(OrderConfirmedEvent event) {
        throw new UnsupportedOperationException(
                "задача 17: outbox — записать событие OrderConfirmed в таблицу outbox (PENDING) "
                        + "в той же транзакции");
    }
}
