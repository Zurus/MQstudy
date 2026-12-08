package com.example.mq.order.events;

import com.example.mq.common.MqProperties;
import com.example.mq.common.RabbitConstants;
import com.example.mq.common.metrics.ConsumerMetrics;
import com.example.mq.common.metrics.ProducerMetrics;
import com.example.mq.common.metrics.RabbitConsumerSampler;
import com.example.mq.common.publishing.ConfirmingPublisher;
import com.example.mq.common.rabbit.RabbitTopology;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.rabbit.listener.RabbitListenerEndpointRegistry;
import org.springframework.amqp.support.converter.Jackson2JsonMessageConverter;
import org.springframework.amqp.support.converter.MessageConverter;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;
import org.springframework.scheduling.annotation.EnableScheduling;

import io.micrometer.core.instrument.MeterRegistry;

import java.util.List;

/**
 * AMQP-настройки order-service (этапы 3-4).
 *
 * order-service в этой топологии И producer (OrderCreated, OrderPaid,
 * OrderCancelled), И consumer (PaymentCompleted).
 *
 * Вся топология (exchange'и трёх типов, очереди, bindings, retry, DLQ) —
 * в ОБЩЕМ классе {@link RabbitTopology} (common): один источник правды,
 * импортится каждым сервисом.
 *
 * Jackson2JsonMessageConverter — события в JSON.
 *
 * Publisher confirms (этап 3) работают на уровне AMQP-протокола:
 * {@link ConfirmingPublisher} открывает канал, включает confirmSelect()
 * и ждёт подтверждения брокера после basicPublish().
 *
 * <p><b>RabbitMQ-режим</b> (этапы 3-4): весь класс активен при
 * {@code app.rabbitmq.enabled=true} (дефолт). В Kafka-режиме (профиль "kafka",
 * этап 5) AMQP-beans order-service не создаются.
 */
@Configuration
@EnableScheduling // Этап 9: RabbitConsumerSampler (mq.queue.depth)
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
                                                   ObjectMapper objectMapper,
                                                   ProducerMetrics producerMetrics) {
        // Этап 9: метрика mq.producer.messages.sent + заголовок correlationId
        return new ConfirmingPublisher(connectionFactory, properties, objectMapper,
                producerMetrics);
    }

    /** Этап 9: метрики consumer'а (mq.consumer.*) для Rabbit-режима. */
    @Bean
    public ConsumerMetrics consumerMetrics(MeterRegistry registry) {
        return new ConsumerMetrics(registry, "order-service");
    }

    /** Этап 10: метрики saga-компенсаций (mq.saga.compensations). */
    @Bean
    public com.example.mq.common.metrics.SagaMetrics sagaMetrics(MeterRegistry registry) {
        return new com.example.mq.common.metrics.SagaMetrics(registry, "order-service");
    }

    /** Этап 9: метрики продюсера (mq.producer.messages.sent) для Rabbit-режима. */
    @Bean
    public ProducerMetrics producerMetrics(MeterRegistry registry) {
        return new ProducerMetrics(registry, "order-service");
    }

    /**
     * Этап 9: глубина очередей + активные consumer'ы (mq.queue.depth,
     * mq.consumer.active): очередь payment-completed и DLQ (размер DLQ в
     * Rabbit-режиме — тоже метрика).
     */
    @Bean
    public RabbitConsumerSampler rabbitConsumerSampler(ConnectionFactory connectionFactory,
                                                       RabbitListenerEndpointRegistry registry,
                                                       ConsumerMetrics metrics) {
        return new RabbitConsumerSampler(connectionFactory, registry,
                List.of(RabbitConstants.PAYMENT_COMPLETED_QUEUE, RabbitConstants.DLQ), metrics);
    }
}
