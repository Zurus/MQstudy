package com.example.mq.order.events;

import com.example.mq.common.PaymentCompletedEvent;
import com.example.mq.common.RabbitConstants;
import com.example.mq.order.service.OrderService;
import com.rabbitmq.client.Channel;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.amqp.support.AmqpHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

import java.io.IOException;

/**
 * Consumer order-service: слушает PaymentCompleted.
 *
 * Manual acknowledgement: сообщение подтверждается (basicAck) ТОЛЬКО после
 * успешной обработки. Если обработка бросит исключение, ack не отправится,
 * и брокер передоставит сообщение (явным retry/DLQ это управляется на этапе 3).
 */
@Component
public class PaymentCompletedListener {

    private static final Logger log = LoggerFactory.getLogger(PaymentCompletedListener.class);

    private final OrderService orderService;

    public PaymentCompletedListener(OrderService orderService) {
        this.orderService = orderService;
    }

    @RabbitListener(queues = RabbitConstants.PAYMENT_COMPLETED_QUEUE, ackMode = "MANUAL")
    public void onPaymentCompleted(PaymentCompletedEvent event, Channel channel,
                                   @Header(AmqpHeaders.DELIVERY_TAG) long deliveryTag)
            throws IOException {
        log.info("Received PaymentCompleted: eventId={}, orderId={}, correlationId={}",
                event.eventId(), event.orderId(), event.correlationId());

        orderService.handlePaymentCompleted(event);

        log.info("Processed PaymentCompleted (acked): eventId={}, orderId={}, correlationId={}",
                event.eventId(), event.orderId(), event.correlationId());
        channel.basicAck(deliveryTag, false);
    }
}
