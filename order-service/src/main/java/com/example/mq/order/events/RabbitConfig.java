package com.example.mq.order.events;

import com.example.mq.common.MqProperties;
import com.example.mq.common.RabbitConstants;
import com.example.mq.common.publishing.ConfirmingPublisher;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.BindingBuilder;
import org.springframework.amqp.core.ExchangeBuilder;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.QueueBuilder;
import org.springframework.amqp.core.TopicExchange;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.support.converter.Jackson2JsonMessageConverter;
import org.springframework.amqp.support.converter.MessageConverter;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.Map;

/**
 * AMQP-настройки order-service (этап 3: retry + DLQ + publisher confirms).
 *
 * order-service в этой топологии И producer (OrderCreated),
 * И consumer (PaymentCompleted).
 *
 * Топология (объявляется ОБА сервисами целиком — идентичные объявления
 * не конфликтуют; упрощение этапов 2-3):
 *
 *   orders.exchange (topic)
 *     ├── order.created           -> payments.order-created   [DLX: orders.exchange.dlx]
 *     ├── payment.completed       -> orders.payment-completed [DLX: orders.exchange.dlx]
 *     ├── order.created.retry     -> payments.order-created.retry [TTL -> orders.exchange / order.created]
 *     └── payment.completed.retry -> orders.payment-completed.retry [TTL -> orders.exchange / payment.completed]
 *
 *   orders.exchange.dlx (topic)
 *     ├── order.created.dlq       -> orders.dlq
 *     └── payment.completed.dlq   -> orders.dlq
 *
 * Jackson2JsonMessageConverter — события в JSON.
 *
 * Publisher confirms (этап 3) работают на уровне AMQP-протокола:
 * {@link ConfirmingPublisher} открывает канал, включает confirmSelect()
 * и ждёт подтверждения брокера после basicPublish().
 */
@Configuration
@EnableConfigurationProperties(MqProperties.class)
public class RabbitConfig {

    @Bean
    public Jackson2JsonMessageConverter jackson2JsonMessageConverter(ObjectMapper objectMapper) {
        return new Jackson2JsonMessageConverter(objectMapper);
    }

    @Bean
    public RabbitTemplate rabbitTemplate(ConnectionFactory connectionFactory,
                                         MessageConverter messageConverter) {
        // RabbitTemplate используется для служебных операций (spy-очереди в тестах
        // и т.п.). Публикация событий идёт через ConfirmingPublisher
        // (publisher confirms на уровне AMQP-протокола).
        RabbitTemplate template = new RabbitTemplate(connectionFactory);
        template.setMessageConverter(messageConverter);
        return template;
    }

    /** Публикатор с publisher confirms — единственный путь отправки событий. */
    @Bean
    public ConfirmingPublisher confirmingPublisher(ConnectionFactory connectionFactory,
                                                   MqProperties properties,
                                                   ObjectMapper objectMapper) {
        return new ConfirmingPublisher(connectionFactory, properties, objectMapper);
    }

    // ---------- exchange'и ----------

    @Bean
    public TopicExchange ordersExchange() {
        return ExchangeBuilder.topicExchange(RabbitConstants.EXCHANGE).durable(true).build();
    }

    @Bean
    public TopicExchange deadLetterExchange() {
        return ExchangeBuilder.topicExchange(RabbitConstants.DLX).durable(true).build();
    }

    // ---------- основные очереди (dead-letter в DLX) ----------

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

    // ---------- retry-очереди (TTL -> обратно в основной exchange) ----------

    @Bean
    public Queue orderCreatedRetryQueue() {
        return new Queue(RabbitConstants.ORDER_CREATED_RETRY_QUEUE, true, false, false, Map.of(
                "x-dead-letter-exchange", RabbitConstants.EXCHANGE,
                "x-dead-letter-routing-key", RabbitConstants.ORDER_CREATED_ROUTING_KEY));
    }

    @Bean
    public Queue paymentCompletedRetryQueue() {
        return new Queue(RabbitConstants.PAYMENT_COMPLETED_RETRY_QUEUE, true, false, false, Map.of(
                "x-dead-letter-exchange", RabbitConstants.EXCHANGE,
                "x-dead-letter-routing-key", RabbitConstants.PAYMENT_COMPLETED_ROUTING_KEY));
    }

    // ---------- dead-letter queue ----------

    @Bean
    public Queue deadLetterQueue() {
        return QueueBuilder.durable(RabbitConstants.DLQ).build();
    }

    // ---------- bindings основного потока ----------

    @Bean
    public Binding orderCreatedBinding() {
        return BindingBuilder.bind(orderCreatedQueue())
                .to(ordersExchange())
                .with(RabbitConstants.ORDER_CREATED_ROUTING_KEY);
    }

    @Bean
    public Binding paymentCompletedBinding() {
        return BindingBuilder.bind(paymentCompletedQueue())
                .to(ordersExchange())
                .with(RabbitConstants.PAYMENT_COMPLETED_ROUTING_KEY);
    }

    // ---------- bindings retry-потока ----------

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

    // ---------- bindings DLQ ----------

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
