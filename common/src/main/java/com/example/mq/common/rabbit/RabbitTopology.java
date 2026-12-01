package com.example.mq.common.rabbit;

import com.example.mq.common.RabbitConstants;
import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.BindingBuilder;
import org.springframework.amqp.core.DirectExchange;
import org.springframework.amqp.core.ExchangeBuilder;
import org.springframework.amqp.core.FanoutExchange;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.QueueBuilder;
import org.springframework.amqp.core.TopicExchange;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.Map;

/**
 * ЕДИНАЯ топология RabbitMQ всего проекта (этап 4) — общий @Configuration,
 * который импортирует КАЖДЫЙ сервис. Идентичные (дurable) объявления не
 * конфликтуют: если два сервиса объявят одну и ту же очередь, брокер просто
 * вернёт то же объявление. Благодаря этому очередь существует, даже если
 * «чужой» сервис не запущен (событие ждёт в ней).
 *
 * <p>Три функциональных exchange'а трёх типов (этап 4) + DLX (этап 3):
 *
 * <pre>
 * orders.direct (DIRECT)                    orders.fanout (FANOUT)
 *   [order.created] -> payments.order-created    (все) -> audit.events
 *
 * orders.exchange (TOPIC)
 *   [order.created]           -> inventory.order-created
 *   [order.created]           -> notifications.order-events
 *   [order.paid]              -> notifications.order-events
 *   [payment.completed]       -> orders.payment-completed
 *   [order.created.retry]     -> payments.order-created.retry
 *   [payment.completed.retry] -> orders.payment-completed.retry
 *
 * orders.exchange.dlx (TOPIC)
 *   [order.created.dlq]       -> orders.dlq
 *   [payment.completed.dlq]   -> orders.dlq
 * </pre>
 *
 * <p>Схема: direct — «точечная» доставка (платёж по одному binding key),
 * topic — фильтрация событий по routing key (в т.ч. паттерны),
 * fanout — «копия всем» (audit). Подробности — в README, раздел «Этап 4».
 */
@Configuration
public class RabbitTopology {

    // ---------- exchange'и ----------

    @Bean
    public TopicExchange ordersExchange() {
        return ExchangeBuilder.topicExchange(RabbitConstants.EXCHANGE).durable(true).build();
    }

    @Bean
    public DirectExchange ordersDirectExchange() {
        return ExchangeBuilder.directExchange(RabbitConstants.EXCHANGE_DIRECT).durable(true).build();
    }

    @Bean
    public FanoutExchange ordersFanoutExchange() {
        return ExchangeBuilder.fanoutExchange(RabbitConstants.EXCHANGE_FANOUT).durable(true).build();
    }

    @Bean
    public TopicExchange deadLetterExchange() {
        return ExchangeBuilder.topicExchange(RabbitConstants.DLX).durable(true).build();
    }

    // ---------- основные очереди ----------

    /** Платёжи: с DLX (этап 3 — retry-цикл и DLQ работают на этой очереди). */
    @Bean
    public Queue orderCreatedQueue() {
        return new Queue(RabbitConstants.ORDER_CREATED_QUEUE, true, false, false, Map.of(
                "x-dead-letter-exchange", RabbitConstants.DLX,
                "x-dead-letter-routing-key", RabbitConstants.ORDER_CREATED_DLQ_ROUTING_KEY));
    }

    @Bean
    public Queue paymentCompletedQueue() {
        return new Queue(RabbitConstants.PAYMENT_COMPLETED_QUEUE, true, false, false, Map.of(
                "x-dead-letter-exchange", RabbitConstants.DLX,
                "x-dead-letter-routing-key", RabbitConstants.PAYMENT_COMPLETED_DLQ_ROUTING_KEY));
    }

    /**
     * Очереди «новых» сервисов этапа 4 без DLX: их consumer'ы простые
     * (auto-ack, логирование ошибок) — отклонять сообщения они не умеют,
     * dead-letter настраивать нечего. Полная надёжность у них — позже.
     */
    @Bean
    public Queue inventoryQueue() {
        return QueueBuilder.durable(RabbitConstants.INVENTORY_QUEUE).build();
    }

    @Bean
    public Queue notificationsQueue() {
        return QueueBuilder.durable(RabbitConstants.NOTIFICATIONS_QUEUE).build();
    }

    @Bean
    public Queue auditQueue() {
        return QueueBuilder.durable(RabbitConstants.AUDIT_QUEUE).build();
    }

    // ---------- retry-очереди (TTL -> обратно в функциональный exchange) ----------

    /**
     * После TTL брокер dead-letter'ит сообщение в orders.direct (не в topic!):
     * очередь платежей в этапе 4 получает order.created ТОЛЬКО через direct
     * exchange, поэтому и возврат retry-копии идёт через тот же direct.
     */
    @Bean
    public Queue orderCreatedRetryQueue() {
        return new Queue(RabbitConstants.ORDER_CREATED_RETRY_QUEUE, true, false, false, Map.of(
                "x-dead-letter-exchange", RabbitConstants.EXCHANGE_DIRECT,
                "x-dead-letter-routing-key", RabbitConstants.ORDER_CREATED_ROUTING_KEY));
    }

    @Bean
    public Queue paymentCompletedRetryQueue() {
        return new Queue(RabbitConstants.PAYMENT_COMPLETED_RETRY_QUEUE, true, false, false, Map.of(
                "x-dead-letter-exchange", RabbitConstants.EXCHANGE,
                "x-dead-letter-routing-key", RabbitConstants.PAYMENT_COMPLETED_ROUTING_KEY));
    }

    // ---------- dead-letter queue (этап 3) ----------

    @Bean
    public Queue deadLetterQueue() {
        return QueueBuilder.durable(RabbitConstants.DLQ).build();
    }

    // ---------- bindings: DIRECT (платёж — только order.created) ----------

    @Bean
    public Binding orderCreatedDirectBinding() {
        return BindingBuilder.bind(orderCreatedQueue())
                .to(ordersDirectExchange())
                .with(RabbitConstants.ORDER_CREATED_ROUTING_KEY);
    }

    // ---------- bindings: TOPIC (доменные события) ----------

    @Bean
    public Binding paymentCompletedBinding() {
        return BindingBuilder.bind(paymentCompletedQueue())
                .to(ordersExchange())
                .with(RabbitConstants.PAYMENT_COMPLETED_ROUTING_KEY);
    }

    @Bean
    public Binding inventoryOrderCreatedBinding() {
        return BindingBuilder.bind(inventoryQueue())
                .to(ordersExchange())
                .with(RabbitConstants.ORDER_CREATED_ROUTING_KEY);
    }

    /** Notification-service получает ДВА события — два binding'а на одну очередь. */
    @Bean
    public Binding notificationsOrderCreatedBinding() {
        return BindingBuilder.bind(notificationsQueue())
                .to(ordersExchange())
                .with(RabbitConstants.ORDER_CREATED_ROUTING_KEY);
    }

    @Bean
    public Binding notificationsOrderPaidBinding() {
        return BindingBuilder.bind(notificationsQueue())
                .to(ordersExchange())
                .with(RabbitConstants.ORDER_PAID_ROUTING_KEY);
    }

    // ---------- bindings: FANOUT (audit — копия всех событий) ----------

    /** У fanout binding key нет: каждая связанная очередь получает каждое сообщение. */
    @Bean
    public Binding auditFanoutBinding() {
        return BindingBuilder.bind(auditQueue()).to(ordersFanoutExchange());
    }

    // ---------- bindings: retry-потока (этап 3) ----------

    @Bean
    public Binding orderCreatedRetryBinding() {
        return BindingBuilder.bind(orderCreatedRetryQueue())
                .to(ordersExchange())
                .with(RabbitConstants.ORDER_CREATED_RETRY_ROUTING_KEY);
    }

    @Bean
    public Binding paymentCompletedRetryBinding() {
        return BindingBuilder.bind(paymentCompletedRetryQueue())
                .to(ordersExchange())
                .with(RabbitConstants.PAYMENT_COMPLETED_RETRY_ROUTING_KEY);
    }

    // ---------- bindings: DLQ (этап 3) ----------

    @Bean
    public Binding dlqOrderCreatedBinding() {
        return BindingBuilder.bind(deadLetterQueue())
                .to(deadLetterExchange())
                .with(RabbitConstants.ORDER_CREATED_DLQ_ROUTING_KEY);
    }

    @Bean
    public Binding dlqPaymentCompletedBinding() {
        return BindingBuilder.bind(deadLetterQueue())
                .to(deadLetterExchange())
                .with(RabbitConstants.PAYMENT_COMPLETED_DLQ_ROUTING_KEY);
    }
}
