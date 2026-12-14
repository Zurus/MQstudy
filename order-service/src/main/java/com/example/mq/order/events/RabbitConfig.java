package com.example.mq.order.events;

import com.example.mq.common.MqProperties;
import com.example.mq.common.metrics.SagaMetrics;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * ЗАГЛУШКА (ветка learn, P3): AMQP-настройки order-service вырезаны —
 * вернутся в задачах 01–09 (RabbitMQ), из них здесь нужны:
 * 01 (топология + публикация), 04 (listener PaymentCompleted),
 * 08 (publisher confirms), 24/26 (метрики consumer/producer — P5).
 *
 * <p>Эталон (тег reference/v1.0):
 * <pre>git show reference/v1.0:order-service/src/main/java/com/example/mq/order/events/RabbitConfig.java</pre>
 *
 * <p>Чего нет пока (было в эталоне): @Import(RabbitTopology), бёны
 * Jackson2JsonMessageConverter, RabbitTemplate, ConfirmingPublisher,
 * ConsumerMetrics, ProducerMetrics, RabbitConsumerSampler, @EnableScheduling.
 *
 * <p>Оставлен бён {@link SagaMetrics}: OrderService требует его в
 * RabbitMQ-режиме (в Kafka-режиме его даёт KafkaConfig).
 */
@Configuration
@EnableConfigurationProperties(MqProperties.class)
@ConditionalOnProperty(prefix = "app.rabbitmq", name = "enabled", havingValue = "true", matchIfMissing = true)
public class RabbitConfig {

    @Bean
    public SagaMetrics sagaMetrics(MeterRegistry registry) {
        return new SagaMetrics(registry, "order-service");
    }
}
