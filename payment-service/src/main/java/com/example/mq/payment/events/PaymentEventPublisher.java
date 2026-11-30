package com.example.mq.payment.events;

import com.example.mq.common.PaymentCompletedEvent;
import com.example.mq.common.RabbitConstants;
import com.example.mq.common.errors.EventPublishException;
import com.example.mq.common.publishing.ConfirmingPublisher;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/**
 * Producer payment-service: публикует PaymentCompleted (этап 3 — с publisher confirms).
 *
 * <p>Публикация считается успешной только после подтверждения брокера.
 * Без подтверждения бросается {@link EventPublishException}, и сообщение
 * OrderCreated НЕ получит ack (listener переправит его в retry-очередь,
 * а после исчерпания retry — в DLQ). Это защищает от сценария
 * «платёж выполнен, а событие о нём потеряно».
 */
@Component
public class PaymentEventPublisher {

    private static final Logger log = LoggerFactory.getLogger(PaymentEventPublisher.class);

    private final ConfirmingPublisher publisher;

    public PaymentEventPublisher(ConfirmingPublisher publisher) {
        this.publisher = publisher;
    }

    public void publishPaymentCompleted(PaymentCompletedEvent event) {
        log.info("Publishing PaymentCompleted (publisher confirms on): eventId={}, paymentId={}, "
                        + "orderId={}, correlationId={} -> {} [{}]",
                event.eventId(), event.paymentId(), event.orderId(), event.correlationId(),
                RabbitConstants.EXCHANGE, RabbitConstants.PAYMENT_COMPLETED_ROUTING_KEY);
        publisher.publish(RabbitConstants.EXCHANGE, RabbitConstants.PAYMENT_COMPLETED_ROUTING_KEY,
                "PaymentCompleted " + event.eventId(), event);
        // при отсутствии подтверждения ConfirmingPublisher бросит EventPublishException
    }
}
