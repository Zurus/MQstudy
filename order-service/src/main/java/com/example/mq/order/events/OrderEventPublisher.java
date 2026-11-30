package com.example.mq.order.events;

import com.example.mq.common.OrderCreatedEvent;
import com.example.mq.common.RabbitConstants;
import com.example.mq.common.errors.EventPublishException;
import com.example.mq.common.publishing.ConfirmingPublisher;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/**
 * Producer order-service: публикует OrderCreated (этап 3 — с publisher confirms).
 *
 * <p>Публикация считается успешной только после подтверждения брокера
 * (confirm select mode, см. {@link ConfirmingPublisher}). Если подтверждения
 * нет (nack, таймаут, брокер недоступен), бросается
 * {@link EventPublishException}: событие НЕ считается доставленным,
 * сбой распространяется на вызывающий код (REST-запрос получает 500,
 * заказ остаётся CREATED). «Тихая» потеря события исключена;
 * решение «записать событие в БД вместе с заказом» — outbox (этап 4).
 */
@Component
public class OrderEventPublisher {

    private static final Logger log = LoggerFactory.getLogger(OrderEventPublisher.class);

    private final ConfirmingPublisher publisher;

    public OrderEventPublisher(ConfirmingPublisher publisher) {
        this.publisher = publisher;
    }

    public void publishOrderCreated(OrderCreatedEvent event) {
        log.info("Publishing OrderCreated (publisher confirms on): eventId={}, orderId={}, "
                        + "correlationId={} -> {} [{}]",
                event.eventId(), event.orderId(), event.correlationId(),
                RabbitConstants.EXCHANGE, RabbitConstants.ORDER_CREATED_ROUTING_KEY);
        publisher.publish(RabbitConstants.EXCHANGE, RabbitConstants.ORDER_CREATED_ROUTING_KEY,
                "OrderCreated " + event.eventId(), event);
        // при отсутствии подтверждения ConfirmingPublisher бросит EventPublishException
    }
}
