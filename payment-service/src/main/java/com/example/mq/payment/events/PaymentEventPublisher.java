package com.example.mq.payment.events;

import com.example.mq.common.PaymentCompletedEvent;
import com.example.mq.common.RabbitConstants;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.stereotype.Component;

/**
 * Producer payment-service: публикует PaymentCompleted в общий exchange
 * (routing key payment.completed -> очередь order-service).
 */
@Component
public class PaymentEventPublisher {

    private static final Logger log = LoggerFactory.getLogger(PaymentEventPublisher.class);

    private final RabbitTemplate rabbitTemplate;

    public PaymentEventPublisher(RabbitTemplate rabbitTemplate) {
        this.rabbitTemplate = rabbitTemplate;
    }

    public void publishPaymentCompleted(PaymentCompletedEvent event) {
        rabbitTemplate.convertAndSend(
                RabbitConstants.EXCHANGE,
                RabbitConstants.PAYMENT_COMPLETED_ROUTING_KEY,
                event);
        log.info("Published PaymentCompleted: eventId={}, paymentId={}, orderId={}, "
                        + "correlationId={} -> exchange={}, routingKey={}",
                event.eventId(), event.paymentId(), event.orderId(), event.correlationId(),
                RabbitConstants.EXCHANGE, RabbitConstants.PAYMENT_COMPLETED_ROUTING_KEY);
    }
}
