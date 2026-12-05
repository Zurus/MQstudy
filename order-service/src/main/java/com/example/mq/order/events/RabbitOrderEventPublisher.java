package com.example.mq.order.events;

import com.example.mq.common.OrderCancelledEvent;
import com.example.mq.common.OrderConfirmedEvent;
import com.example.mq.common.OrderCreatedEvent;
import com.example.mq.common.OrderFailedEvent;
import com.example.mq.common.OrderPaidEvent;
import com.example.mq.common.RabbitConstants;
import com.example.mq.common.publishing.ConfirmingPublisher;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

/**
 * Producer order-service на RabbitMQ (этапы 3-4): публикует события заказа
 * с publisher confirms. Активен при {@code app.rabbitmq.enabled=true}
 * (дефолт); в Kafka-режиме (этап 5) его заменяет
 * {@link KafkaOrderEventPublisher}.
 *
 * <p>Публикация считается успешной только после подтверждения брокера
 * (confirm select mode, см. {@link ConfirmingPublisher}). Если подтверждения
 * нет (nack, таймаут, брокер недоступен), бросается
 * {@link com.example.mq.common.errors.EventPublishException}: событие НЕ
 * считается доставленным, сбой распространяется на вызывающий код
 * (REST-запрос получает 500, заказ остаётся в текущем статусе).
 *
 * <p>Маршрутизация этапа 4 — куда публикуется каждое событие:
 * <ul>
 *   <li>{@code OrderCreated} — в ТРИ exchange'а:
 *       <ul>
 *         <li>{@code orders.direct} [order.created] → payment-service
 *             (direct: точное совпадение binding key);</li>
 *         <li>{@code orders.exchange} [order.created] → inventory-service
 *             и notification-service (topic: фильтрация по routing key);</li>
 *         <li>{@code orders.fanout} → audit-service (копия всем).</li>
 *       </ul></li>
 *   <li>{@code OrderPaid} / {@code OrderCancelled} — в {@code orders.exchange}
 *       (topic: order.paid / order.cancelled) + {@code orders.fanout} (audit).</li>
 * </ul>
 *
 * <p>Учебное замечание: несколько публикаций одного «факта» — это
 * осознанное упрощение (каждый exchange делает свою работу). Частичная
 * доставка (первая публикация подтверждена, вторая упала) возможна;
 * полное решение «факт + все его копии атомарно» — outbox (этап 6).
 */
@Component
@ConditionalOnProperty(prefix = "app.rabbitmq", name = "enabled", havingValue = "true", matchIfMissing = true)
public class RabbitOrderEventPublisher implements OrderEventPublisher {

    private static final Logger log = LoggerFactory.getLogger(RabbitOrderEventPublisher.class);

    private final ConfirmingPublisher publisher;

    public RabbitOrderEventPublisher(ConfirmingPublisher publisher) {
        this.publisher = publisher;
    }

    /** OrderCreated: direct (payment) + topic (inventory, notification) + fanout (audit). */
    @Override
    public void publishOrderCreated(OrderCreatedEvent event) {
        log.info("Publishing OrderCreated (publisher confirms on): eventId={}, orderId={}, "
                        + "correlationId={} -> {} + {} + {} [{}]",
                event.eventId(), event.orderId(), event.correlationId(),
                RabbitConstants.EXCHANGE_DIRECT, RabbitConstants.EXCHANGE,
                RabbitConstants.EXCHANGE_FANOUT, RabbitConstants.ORDER_CREATED_ROUTING_KEY);
        // при отсутствии подтверждения ConfirmingPublisher бросит EventPublishException
        publisher.publish(RabbitConstants.EXCHANGE_DIRECT, RabbitConstants.ORDER_CREATED_ROUTING_KEY,
                "OrderCreated " + event.eventId(), event);
        publisher.publish(RabbitConstants.EXCHANGE, RabbitConstants.ORDER_CREATED_ROUTING_KEY,
                "OrderCreated " + event.eventId(), event);
        publisher.publish(RabbitConstants.EXCHANGE_FANOUT, RabbitConstants.ORDER_CREATED_ROUTING_KEY,
                "OrderCreated " + event.eventId(), event);
    }

    /** OrderPaid: topic (notification) + fanout (audit). */
    @Override
    public void publishOrderPaid(OrderPaidEvent event) {
        log.info("Publishing OrderPaid (publisher confirms on): eventId={}, orderId={}, "
                        + "correlationId={} -> {} + {} [{}]",
                event.eventId(), event.orderId(), event.correlationId(),
                RabbitConstants.EXCHANGE, RabbitConstants.EXCHANGE_FANOUT,
                RabbitConstants.ORDER_PAID_ROUTING_KEY);
        publisher.publish(RabbitConstants.EXCHANGE, RabbitConstants.ORDER_PAID_ROUTING_KEY,
                "OrderPaid " + event.eventId(), event);
        publisher.publish(RabbitConstants.EXCHANGE_FANOUT, RabbitConstants.ORDER_PAID_ROUTING_KEY,
                "OrderPaid " + event.eventId(), event);
    }

    /** OrderCancelled: topic + fanout (audit). Функциональных потребителей нет. */
    @Override
    public void publishOrderCancelled(OrderCancelledEvent event) {
        log.info("Publishing OrderCancelled (publisher confirms on): eventId={}, orderId={}, "
                        + "correlationId={} -> {} + {} [{}]",
                event.eventId(), event.orderId(), event.correlationId(),
                RabbitConstants.EXCHANGE, RabbitConstants.EXCHANGE_FANOUT,
                RabbitConstants.ORDER_CANCELLED_ROUTING_KEY);
        publisher.publish(RabbitConstants.EXCHANGE, RabbitConstants.ORDER_CANCELLED_ROUTING_KEY,
                "OrderCancelled " + event.eventId(), event);
        publisher.publish(RabbitConstants.EXCHANGE_FANOUT, RabbitConstants.ORDER_CANCELLED_ROUTING_KEY,
                "OrderCancelled " + event.eventId(), event);
    }

    /**
     * OrderFailed (этап 8): saga упала до оплаты — функциональных
     * потребителей нет (копия — audit через fanout). В Kafka-режиме
     * saga-поток живёт в Kafka (см. README «Этап 8»).
     */
    @Override
    public void publishOrderFailed(OrderFailedEvent event) {
        log.info("Publishing OrderFailed (publisher confirms on): eventId={}, orderId={}, "
                        + "correlationId={} -> {} + {} [{}]",
                event.eventId(), event.orderId(), event.correlationId(),
                RabbitConstants.EXCHANGE, RabbitConstants.EXCHANGE_FANOUT,
                RabbitConstants.ORDER_FAILED_ROUTING_KEY);
        publisher.publish(RabbitConstants.EXCHANGE, RabbitConstants.ORDER_FAILED_ROUTING_KEY,
                "OrderFailed " + event.eventId(), event);
        publisher.publish(RabbitConstants.EXCHANGE_FANOUT, RabbitConstants.ORDER_FAILED_ROUTING_KEY,
                "OrderFailed " + event.eventId(), event);
    }

    /**
     * OrderConfirmed (этап 8D): новый тип события — saga happy path
     * завершена. Функциональных потребителей пока нет (копия — audit
     * через fanout); добавление eventType не ломает старые consumer'ы —
     * они его не знают и игнорируют (UNKNOWN_EVENT_TYPE).
     */
    @Override
    public void publishOrderConfirmed(OrderConfirmedEvent event) {
        log.info("Publishing OrderConfirmed (publisher confirms on): eventId={}, orderId={}, "
                        + "correlationId={} -> {} + {} [{}]",
                event.eventId(), event.orderId(), event.correlationId(),
                RabbitConstants.EXCHANGE, RabbitConstants.EXCHANGE_FANOUT,
                RabbitConstants.ORDER_CONFIRMED_ROUTING_KEY);
        publisher.publish(RabbitConstants.EXCHANGE, RabbitConstants.ORDER_CONFIRMED_ROUTING_KEY,
                "OrderConfirmed " + event.eventId(), event);
        publisher.publish(RabbitConstants.EXCHANGE_FANOUT, RabbitConstants.ORDER_CONFIRMED_ROUTING_KEY,
                "OrderConfirmed " + event.eventId(), event);
    }
}
