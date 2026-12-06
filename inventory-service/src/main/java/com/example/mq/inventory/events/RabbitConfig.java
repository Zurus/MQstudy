package com.example.mq.inventory.events;

import com.example.mq.common.MqProperties;
import com.example.mq.common.RabbitConstants;
import com.example.mq.common.metrics.ConsumerMetrics;
import com.example.mq.common.metrics.ProducerMetrics;
import com.example.mq.common.metrics.RabbitConsumerSampler;
import com.example.mq.common.publishing.ConfirmingPublisher;
import com.example.mq.common.rabbit.RabbitTopology;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.listener.RabbitListenerEndpointRegistry;
import org.springframework.amqp.support.converter.Jackson2JsonMessageConverter;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;
import org.springframework.scheduling.annotation.EnableScheduling;

import java.util.List;

/**
 * AMQP-настройки inventory-service (этап 4).
 *
 * inventory-service — consumer (OrderCreated, очередь inventory.order-created,
 * TOPIC exchange) и producer (InventoryReserved/InventoryFailed, topic +
 * fanout-копия для audit). Вся топология — в общем {@link RabbitTopology}.
 */
@Configuration
@EnableScheduling // Этап 9: RabbitConsumerSampler (mq.queue.depth)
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
                                                   ObjectMapper objectMapper,
                                                   ProducerMetrics producerMetrics) {
        // Этап 9: заголовок correlationId + метрика mq.producer.messages.sent
        return new ConfirmingPublisher(connectionFactory, properties, objectMapper,
                producerMetrics);
    }

    /** Этап 9: метрики consumer'а (mq.consumer.*) для Rabbit-режима. */
    @Bean
    public ConsumerMetrics consumerMetrics(MeterRegistry registry) {
        return new ConsumerMetrics(registry, "inventory-service");
    }

    /** Этап 9: метрики продюсера (mq.producer.messages.sent) для Rabbit-режима. */
    @Bean
    public ProducerMetrics producerMetrics(MeterRegistry registry) {
        return new ProducerMetrics(registry, "inventory-service");
    }

    /**
     * Этап 9: глубина очереди + активные consumer'ы (mq.queue.depth,
     * mq.consumer.active) для очереди inventory.order-created.
     */
    @Bean
    public RabbitConsumerSampler rabbitConsumerSampler(ConnectionFactory connectionFactory,
                                                       RabbitListenerEndpointRegistry registry,
                                                       ConsumerMetrics metrics) {
        return new RabbitConsumerSampler(connectionFactory, registry,
                List.of(RabbitConstants.INVENTORY_QUEUE), metrics);
    }
}
