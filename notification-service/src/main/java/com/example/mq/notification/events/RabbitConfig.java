package com.example.mq.notification.events;

import com.example.mq.common.RabbitConstants;
import com.example.mq.common.metrics.ConsumerMetrics;
import com.example.mq.common.metrics.RabbitConsumerSampler;
import com.example.mq.common.rabbit.RabbitTopology;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.listener.RabbitListenerEndpointRegistry;
import org.springframework.amqp.support.converter.Jackson2JsonMessageConverter;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;
import org.springframework.scheduling.annotation.EnableScheduling;

import java.util.List;

/**
 * AMQP-настройки notification-service (этап 4).
 *
 * notification-service — только consumer (очередь notifications.order-events,
 * два binding'а на TOPIC exchange). Вся топология — в общем
 * {@link RabbitTopology}.
 */
@Configuration
@EnableScheduling // Этап 9: RabbitConsumerSampler (mq.queue.depth)
@Import(RabbitTopology.class)
public class RabbitConfig {

    @Bean
    public Jackson2JsonMessageConverter jackson2JsonMessageConverter(ObjectMapper objectMapper) {
        return new Jackson2JsonMessageConverter(objectMapper);
    }

    /** Этап 9: метрики consumer'а (mq.consumer.*). */
    @Bean
    public ConsumerMetrics consumerMetrics(MeterRegistry registry) {
        return new ConsumerMetrics(registry, "notification-service");
    }

    /**
     * Этап 9: глубина очереди + активные consumer'ы (mq.queue.depth,
     * mq.consumer.active) для очереди notifications.order-events.
     */
    @Bean
    public RabbitConsumerSampler rabbitConsumerSampler(ConnectionFactory connectionFactory,
                                                       RabbitListenerEndpointRegistry registry,
                                                       ConsumerMetrics metrics) {
        return new RabbitConsumerSampler(connectionFactory, registry,
                List.of(RabbitConstants.NOTIFICATIONS_QUEUE), metrics);
    }
}
