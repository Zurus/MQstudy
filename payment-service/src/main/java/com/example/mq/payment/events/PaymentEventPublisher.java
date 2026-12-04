package com.example.mq.payment.events;

import com.example.mq.common.PaymentCompletedEvent;
import com.example.mq.common.PaymentRefundedEvent;
import com.example.mq.common.RabbitConstants;
import com.example.mq.common.errors.EventPublishException;
import com.example.mq.common.publishing.ConfirmingPublisher;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

/**
 * Producer payment-service: публикует PaymentCompleted (этап 3 — publisher
 * confirms; этап 4 — topic + fanout-копия для audit).
 *
 * <p>Публикация считается успешной только после подтверждения брокера.
 * Без подтверждения бросается {@link EventPublishException}, и сообщение
 * OrderCreated НЕ получит ack (listener переправит его в retry-очередь,
 * а после исчерпания retry — в DLQ). Это защищает от сценария
 * «платёж выполнен, а событие о нём потеряно».
 *
 * <p>Маршрутизация (этап 4):
 * <ul>
 *   <li>{@code orders.exchange} (topic, key {@code payment.completed})
 *       → order-service (очередь orders.payment-completed);</li>
 *   <li>{@code orders.fanout} → audit-service (копия всем).</li>
 * </ul>
 *
 * <p>Только RabbitMQ-транспорт (app.rabbitmq.enabled=true, по умолчанию).
 * В Kafka-режиме бён не создаётся — публикует KafkaPaymentEventPublisher.
 */
@Component
@ConditionalOnProperty(prefix = "app.rabbitmq", name = "enabled", havingValue = "true", matchIfMissing = true)
public class PaymentEventPublisher {

    private static final Logger log = LoggerFactory.getLogger(PaymentEventPublisher.class);

    private final ConfirmingPublisher publisher;

    public PaymentEventPublisher(ConfirmingPublisher publisher) {
        this.publisher = publisher;
    }

    public void publishPaymentCompleted(PaymentCompletedEvent event) {
        log.info("Publishing PaymentCompleted (publisher confirms on): eventId={}, paymentId={}, "
                        + "orderId={}, correlationId={} -> {} + {} [{}]",
                event.eventId(), event.paymentId(), event.orderId(), event.correlationId(),
                RabbitConstants.EXCHANGE, RabbitConstants.EXCHANGE_FANOUT,
                RabbitConstants.PAYMENT_COMPLETED_ROUTING_KEY);
        publisher.publish(RabbitConstants.EXCHANGE, RabbitConstants.PAYMENT_COMPLETED_ROUTING_KEY,
                "PaymentCompleted " + event.eventId(), event);
        publisher.publish(RabbitConstants.EXCHANGE_FANOUT, RabbitConstants.PAYMENT_COMPLETED_ROUTING_KEY,
                "PaymentCompleted " + event.eventId(), event);
        // при отсутствии подтверждения ConfirmingPublisher бросит EventPublishException
    }

    /**
     * Этап 8: PaymentRefunded (компенсация). В RabbitMQ-режиме saga-поток
     * не используется (saga — Kafka-этап 8); публикуется как копия
     * (topic + fanout → audit) для полноты контракта событий.
     */
    public void publishPaymentRefunded(PaymentRefundedEvent event) {
        log.info("Publishing PaymentRefunded (publisher confirms on): eventId={}, paymentId={}, "
                        + "orderId={}, correlationId={} -> {} + {} [{}]",
                event.eventId(), event.paymentId(), event.orderId(), event.correlationId(),
                RabbitConstants.EXCHANGE, RabbitConstants.EXCHANGE_FANOUT,
                RabbitConstants.PAYMENT_REFUNDED_ROUTING_KEY);
        publisher.publish(RabbitConstants.EXCHANGE, RabbitConstants.PAYMENT_REFUNDED_ROUTING_KEY,
                "PaymentRefunded " + event.eventId(), event);
        publisher.publish(RabbitConstants.EXCHANGE_FANOUT, RabbitConstants.PAYMENT_REFUNDED_ROUTING_KEY,
                "PaymentRefunded " + event.eventId(), event);
    }
}
