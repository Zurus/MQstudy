package com.example.mq.order.events;

import com.example.mq.common.OrderCreatedEvent;
import com.example.mq.common.RabbitConstants;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.stereotype.Component;

/**
 * Producer order-service: публикует OrderCreated в общий exchange.
 * RabbitTemplate с Jackson2JsonMessageConverter сериализует событие в JSON
 * и добавляет заголовок __TypeId__ с полным именем класса.
 */
@Component
public class OrderEventPublisher {

    private static final Logger log = LoggerFactory.getLogger(OrderEventPublisher.class);

    private final RabbitTemplate rabbitTemplate;

    public OrderEventPublisher(RabbitTemplate rabbitTemplate) {
        this.rabbitTemplate = rabbitTemplate;
    }

    public void publishOrderCreated(OrderCreatedEvent event) {
        rabbitTemplate.convertAndSend(
                RabbitConstants.EXCHANGE,
                RabbitConstants.ORDER_CREATED_ROUTING_KEY,
                event);
        log.info("Published OrderCreated: eventId={}, orderId={}, correlationId={} "
                        + "-> exchange={}, routingKey={}",
                event.eventId(), event.orderId(), event.correlationId(),
                RabbitConstants.EXCHANGE, RabbitConstants.ORDER_CREATED_ROUTING_KEY);
    }
}
