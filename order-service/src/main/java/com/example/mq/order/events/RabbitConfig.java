package com.example.mq.order.events;

import com.example.mq.common.RabbitConstants;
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
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * AMQP-настройки order-service (этап 2).
 *
 * order-service в этой топологии И producer (OrderCreated),
 * И consumer (PaymentCompleted).
 *
 * Упрощение этапа 2: ОБА сервиса объявляют общую топологию целиком
 * (exchange + обе очереди + оба binding) — идентичные объявления не конфликтуют,
 * а очередь существует, даже если «чужой» сервис не запущен (см. тест
 * OrderApiWithoutConsumerIntegrationTest). Кто и что должен объявлять
 * «правильно» — обсудим на этапе с Kafka.
 *
 * Jackson2JsonMessageConverter — события сериализуются в JSON
 * (стандартным ObjectMapper Spring Boot: Instant -> ISO-8601, BigDecimal -> число).
 * Publisher confirms, транзакции AMQP и durability сообщений — этапы 3-4.
 */
@Configuration
public class RabbitConfig {

    @Bean
    public Jackson2JsonMessageConverter jackson2JsonMessageConverter(ObjectMapper objectMapper) {
        return new Jackson2JsonMessageConverter(objectMapper);
    }

    @Bean
    public RabbitTemplate rabbitTemplate(ConnectionFactory connectionFactory,
                                         MessageConverter messageConverter) {
        RabbitTemplate template = new RabbitTemplate(connectionFactory);
        template.setMessageConverter(messageConverter);
        return template;
    }

    @Bean
    public TopicExchange ordersExchange() {
        return ExchangeBuilder.topicExchange(RabbitConstants.EXCHANGE).durable(true).build();
    }

    @Bean
    public Queue orderCreatedQueue() {
        return QueueBuilder.durable(RabbitConstants.ORDER_CREATED_QUEUE).build();
    }

    @Bean
    public Binding orderCreatedBinding() {
        return BindingBuilder.bind(orderCreatedQueue())
                .to(ordersExchange())
                .with(RabbitConstants.ORDER_CREATED_ROUTING_KEY);
    }

    @Bean
    public Queue paymentCompletedQueue() {
        return QueueBuilder.durable(RabbitConstants.PAYMENT_COMPLETED_QUEUE).build();
    }

    @Bean
    public Binding paymentCompletedBinding() {
        return BindingBuilder.bind(paymentCompletedQueue())
                .to(ordersExchange())
                .with(RabbitConstants.PAYMENT_COMPLETED_ROUTING_KEY);
    }
}
