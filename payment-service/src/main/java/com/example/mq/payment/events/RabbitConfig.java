package com.example.mq.payment.events;

import com.example.mq.common.MqProperties;
import com.example.mq.common.publishing.ConfirmingPublisher;
import com.example.mq.common.rabbit.RabbitTopology;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.support.converter.Jackson2JsonMessageConverter;
import org.springframework.amqp.support.converter.MessageConverter;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;

/**
 * AMQP-настройки payment-service (этапы 3-4).
 *
 * payment-service в этой топологии И consumer (OrderCreated, через
 * DIRECT exchange), И producer (PaymentCompleted, topic + fanout-копия).
 *
 * Вся топология (exchange'и трёх типов, очереди, bindings, retry, DLQ) —
 * в ОБЩЕМ классе {@link RabbitTopology} (common): один источник правды,
 * импортится каждым сервисом.
 *
 * Publisher confirms (этап 3) — на уровне AMQP-протокола, см. ConfirmingPublisher.
 *
 * <p><b>RabbitMQ-режим</b> (этапы 3-4): весь класс активен при
 * {@code app.rabbitmq.enabled=true} (дефолт). В Kafka-режиме (профиль "kafka",
 * этап 5) payment-service не трогает RabbitMQ вообще — AMQP-beans не создаются.
 */
@Configuration
@EnableConfigurationProperties(MqProperties.class)
@Import(RabbitTopology.class)
@ConditionalOnProperty(prefix = "app.rabbitmq", name = "enabled", havingValue = "true", matchIfMissing = true)
public class RabbitConfig {

    @Bean
    public Jackson2JsonMessageConverter jackson2JsonMessageConverter(ObjectMapper objectMapper) {
        return new Jackson2JsonMessageConverter(objectMapper);
    }

    @Bean
    public RabbitTemplate rabbitTemplate(ConnectionFactory connectionFactory,
                                         MessageConverter messageConverter) {
        // RabbitTemplate — для служебных операций; публикация событий идёт
        // через ConfirmingPublisher (publisher confirms на уровне AMQP).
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
}
