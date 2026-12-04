package com.example.mq.inventory.events;

import com.example.mq.common.MqProperties;
import com.example.mq.common.publishing.ConfirmingPublisher;
import com.example.mq.common.rabbit.RabbitTopology;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.support.converter.Jackson2JsonMessageConverter;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;

/**
 * AMQP-настройки inventory-service (этап 4).
 *
 * inventory-service — consumer (OrderCreated, очередь inventory.order-created,
 * TOPIC exchange) и producer (InventoryReserved/InventoryFailed, topic +
 * fanout-копия для audit). Вся топология — в общем {@link RabbitTopology}.
 */
@Configuration
@ConditionalOnProperty(prefix = "app.rabbitmq", name = "enabled", havingValue = "true", matchIfMissing = true)
@EnableConfigurationProperties(MqProperties.class)
@Import(RabbitTopology.class)
public class RabbitConfig {

    @Bean
    public Jackson2JsonMessageConverter jackson2JsonMessageConverter(ObjectMapper objectMapper) {
        return new Jackson2JsonMessageConverter(objectMapper);
    }

    /** Публикатор с publisher confirms — единственный путь отправки событий. */
    @Bean
    public ConfirmingPublisher confirmingPublisher(ConnectionFactory connectionFactory,
                                                   MqProperties properties,
                                                   ObjectMapper objectMapper) {
        return new ConfirmingPublisher(connectionFactory, properties, objectMapper);
    }
}
