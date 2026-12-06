package com.example.mq.payment.events;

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
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.support.converter.Jackson2JsonMessageConverter;
import org.springframework.amqp.support.converter.MessageConverter;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;
import org.springframework.scheduling.annotation.EnableScheduling;

import java.util.List;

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
// Этап 8E: периодическая выборка глубины очереди/активных consumer'ов
@EnableScheduling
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
                                                   ObjectMapper objectMapper,
                                                   ProducerMetrics producerMetrics) {
        // Этап 9: заголовок correlationId + метрика mq.producer.messages.sent
        return new ConfirmingPublisher(connectionFactory, properties, objectMapper,
                producerMetrics);
    }

    /** Этап 9: метрики продюсера (mq.producer.messages.sent) для Rabbit-режима. */
    @Bean
    public ProducerMetrics producerMetrics(MeterRegistry registry) {
        return new ProducerMetrics(registry, "payment-service");
    }

    // ==================== Этап 8E: метрики backpressure (RabbitMQ) ====================

    /**
     * Этап 8E: метрики consumer'а payment-service (RabbitMQ-режим):
     * глубина очереди payments.order-created (mq.queue.depth), активные
     * consumer'ы (mq.consumer.active), processing time/error/retry rate.
     * Prefetch/concurrency задаются spring.rabbitmq.listener.simple.*
     * в application.yml (basic.qos — backpressure на уровне клиента).
     */
    @Bean
    public ConsumerMetrics consumerMetrics(MeterRegistry registry) {
        return new ConsumerMetrics(registry, "payment-service");
    }

    /** Выборка глубины очереди (AMQP messageCount) раз в sampler-interval. */
    @Bean
    public RabbitConsumerSampler rabbitConsumerSampler(ConnectionFactory connectionFactory,
                                                       org.springframework.amqp.rabbit.listener.RabbitListenerEndpointRegistry registry,
                                                       ConsumerMetrics metrics) {
        // Этап 9: + DLQ — размер dead-letter очереди тоже метрика
        return new RabbitConsumerSampler(connectionFactory, registry,
                List.of(RabbitConstants.ORDER_CREATED_QUEUE, RabbitConstants.DLQ), metrics);
    }
}
