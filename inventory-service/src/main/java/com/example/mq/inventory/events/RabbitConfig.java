package com.example.mq.inventory.events;

import com.example.mq.common.MqProperties;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Configuration;

/**
 * ЗАГЛУШКА (ветка learn, P3): AMQP-настройки inventory-service вырезаны —
 * вернутся в задачах 01–09 (RabbitMQ): 01 (топология через общий
 * RabbitTopology), 03 (listener OrderCreated + публикация результата
 * резерва), 08 (publisher confirms), 24/26 (метрики — P5).
 *
 * <p>Эталон (тег reference/v1.0):
 * <pre>git show reference/v1.0:inventory-service/src/main/java/com/example/mq/inventory/events/RabbitConfig.java</pre>
 *
 * <p>Чего нет пока (было в эталоне): @Import(RabbitTopology), бёны
 * Jackson2JsonMessageConverter, RabbitTemplate, ConfirmingPublisher,
 * ProducerMetrics, ConsumerMetrics, RabbitConsumerSampler, @EnableScheduling.
 */
@Configuration
@EnableConfigurationProperties(MqProperties.class)
@ConditionalOnProperty(prefix = "app.rabbitmq", name = "enabled", havingValue = "true", matchIfMissing = true)
public class RabbitConfig {
}
