package com.example.mq.payment.events;

import com.example.mq.common.MqProperties;
import com.example.mq.common.metrics.ConsumerMetrics;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * ЗАГЛУШКА (ветка learn, P3): AMQP-настройки payment-service вырезаны —
 * вернутся в задачах 01–09 (RabbitMQ): 01 (listener OrderCreated + топология
 * через общий RabbitTopology), 03 (публикация PaymentCompleted),
 * 08 (publisher confirms), 24/26 (метрики — P5).
 *
 * <p>Эталон (тег reference/v1.0):
 * <pre>git show reference/v1.0:payment-service/src/main/java/com/example/mq/payment/events/RabbitConfig.java</pre>
 *
 * <p>Чего нет пока (было в эталоне): @Import(RabbitTopology), бёны
 * Jackson2JsonMessageConverter, RabbitTemplate, ConfirmingPublisher,
 * ProducerMetrics, RabbitConsumerSampler, @EnableScheduling.
 *
 * <p>Что сохранено: MqProperties (listener'ы/publisher требуют) и
 * ConsumerMetrics — GatewayResilience (задачи 25/27, P5) — безусловный
 * @Component, требующий его в обоих режимах (в эталоне бён был в этом
 * классе и в KafkaConfig).
 */
@Configuration
@EnableConfigurationProperties(MqProperties.class)
@ConditionalOnProperty(prefix = "app.rabbitmq", name = "enabled", havingValue = "true", matchIfMissing = true)
public class RabbitConfig {

    /** Метрики consumer'а (mq.consumer.*) — GatewayResilience (задачи 25/27, P5). */
    @Bean
    public ConsumerMetrics consumerMetrics(MeterRegistry registry) {
        return new ConsumerMetrics(registry, "payment-service");
    }
}
