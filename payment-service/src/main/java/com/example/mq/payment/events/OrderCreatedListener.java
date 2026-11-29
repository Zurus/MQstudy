package com.example.mq.payment.events;

import com.example.mq.common.OrderCreatedEvent;
import com.example.mq.common.RabbitConstants;
import com.example.mq.payment.service.PaymentService;
import com.rabbitmq.client.Channel;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.amqp.support.AmqpHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

import java.io.IOException;

/**
 * Consumer payment-service: слушает OrderCreated.
 *
 * Manual acknowledgement: basicAck отправляется только после успешной
 * обработки (платёж записан, PaymentCompleted опубликован).
 */
@Component
public class OrderCreatedListener {

    private static final Logger log = LoggerFactory.getLogger(OrderCreatedListener.class);

    private final PaymentService paymentService;

    public OrderCreatedListener(PaymentService paymentService) {
        this.paymentService = paymentService;
    }

    @RabbitListener(queues = RabbitConstants.ORDER_CREATED_QUEUE, ackMode = "MANUAL")
    public void onOrderCreated(OrderCreatedEvent event, Channel channel,
                               @Header(AmqpHeaders.DELIVERY_TAG) long deliveryTag)
            throws IOException {
        log.info("Received OrderCreated: eventId={}, orderId={}, correlationId={}",
                event.eventId(), event.orderId(), event.correlationId());

        paymentService.handleOrderCreated(event);

        log.info("Processed OrderCreated (acked): eventId={}, orderId={}, correlationId={}",
                event.eventId(), event.orderId(), event.correlationId());
        channel.basicAck(deliveryTag, false);
    }
}
