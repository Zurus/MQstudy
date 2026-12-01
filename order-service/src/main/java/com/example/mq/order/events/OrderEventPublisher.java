package com.example.mq.order.events;

import com.example.mq.common.OrderCancelledEvent;
import com.example.mq.common.OrderCreatedEvent;
import com.example.mq.common.OrderPaidEvent;
import com.example.mq.common.RabbitConstants;
import com.example.mq.common.publishing.ConfirmingPublisher;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/**
 * Producer order-service (этапы 3-4): публикует события заказа
 * с publisher confirms.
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
 * полное решение «факт + все его копии атомарно» — outbox (этап 5).
 */
@Component
public class OrderEventPublisher {

    private static final Logger log = LoggerFactory.getLogger(OrderEventPublisher.class);

    private final ConfirmingPublisher publisher;

    public OrderEventPublisher(ConfirmingPublisher publisher) {
        this.publisher = publisher;
    }

    /** OrderCreated: direct (payment) + topic (inventory, notification) + fanout (audit). */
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
}
