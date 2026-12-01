package com.example.mq.notification.events;

import com.example.mq.common.rabbit.RabbitTopology;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.amqp.support.converter.Jackson2JsonMessageConverter;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;

/**
 * AMQP-настройки notification-service (этап 4).
 *
 * notification-service — только consumer (очередь notifications.order-events,
 * два binding'а на TOPIC exchange). Вся топология — в общем
 * {@link RabbitTopology}.
 */
@Configuration
@Import(RabbitTopology.class)
public class RabbitConfig {

    @Bean
    public Jackson2JsonMessageConverter jackson2JsonMessageConverter(ObjectMapper objectMapper) {
        return new Jackson2JsonMessageConverter(objectMapper);
    }
}
