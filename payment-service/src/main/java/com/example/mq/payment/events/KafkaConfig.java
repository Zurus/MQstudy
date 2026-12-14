package com.example.mq.payment.events;

import com.example.mq.common.MqProperties;
import com.example.mq.common.dlq.KafkaDlqConfig;
import com.example.mq.common.metrics.ConsumerMetrics;
import com.example.mq.common.metrics.ProducerMetrics;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;

import java.util.HashMap;
import java.util.Map;

/**
 * ЗАГЛУШКА (ветка learn, P4): Kafka-настройки payment-service вырезаны —
 * вернутся в задачах 10–13 (Kafka) и 24–28 (надёжность Kafka-режима).
 *
 * <p>Эталон (тег reference/v1.0):
 * <pre>git show reference/v1.0:payment-service/src/main/java/com/example/mq/payment/events/KafkaConfig.java</pre>
 *
 * <p>Что сохранено (нужно сохранившимся до P5 компонентам):
 * <ul>
 *   <li>MqProperties + @Import(KafkaDlqConfig) — каркас Kafka-режима
 *       (задача 10);</li>
 *   <li>producer-инфраструктура (acks=all, idempotent — эталон задач
 *       10/13) и ProducerMetrics — KafkaPaymentEventPublisher (задачи
 *       19/20, P5) публикует PaymentCompleted в payments.events через
 *       KafkaTemplate;</li>
 *   <li>ConsumerMetrics — GatewayResilience (задачи 25/27, P5) —
 *       безусловный @Component, требует бён в обоих режимах.</li>
 * </ul>
 *
 * <p>Чего нет пока (было в эталоне): @EnableKafka + ConsumerFactory +
 * KafkaListenerContainerFactory (ручной offset: enable.auto.commit=false,
 * AckMode.MANUAL — задача 13) — consumer'ы payment-service пока вырезаны:
 * KafkaOrdersEventsListener (задача 10) и KafkaDeadLetterListener
 * (задача 14) — заглушки без @KafkaListener; KafkaConsumerPipeline
 * paymentsEventsPipeline (задача 14); DlqReplayer ordersEventsDltReplayer
 * (задача 28); KafkaLagSampler paymentsEventsLagSampler (задача 26).
 */
@Configuration
@ConditionalOnProperty(prefix = "app.kafka", name = "enabled", havingValue = "true")
// MqProperties регистрируется здесь, а не только в RabbitConfig: в Kafka-
// режиме RabbitConfig выключен, а MqProperties нужен publisher'у
// (acks=all, таймаут) и resilience-компонентам.
@EnableConfigurationProperties(MqProperties.class)
// Этап 8C: общая DLQ-поддержка из common (в эталоне — метрики + replay-
// контроллеры; в заглушке P4 — DlqMetrics/MeterRegistry, см. KafkaDlqConfig).
@Import(KafkaDlqConfig.class)
public class KafkaConfig {

    @Bean
    public KafkaTemplate<String, String> kafkaTemplate(ProducerFactory<String, String> producerFactory) {
        return new KafkaTemplate<>(producerFactory);
    }

    /**
     * Producer: acks=all — запись подтверждена ВСЕМИ влидерами/репликами.
     * Этап 13: idempotent producer (enable.idempotence, app.mq.producer.*).
     */
    @Bean
    public ProducerFactory<String, String> kafkaProducerFactory(
            @Value("${spring.kafka.bootstrap-servers}") String bootstrapServers,
            MqProperties properties) {
        Map<String, Object> props = new HashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG,
                properties.getProducer().isIdempotent());
        props.put(ProducerConfig.RETRIES_CONFIG,
                properties.getProducer().getRetries());
        props.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG,
                properties.getProducer().getDeliveryTimeout().toMillis());
        // listener'ы блокируют на send/ack (acks=all); без явного max.block.ms
        // KafkaException летел бы почти сразу при недоступном брокере.
        props.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 5000);
        return new DefaultKafkaProducerFactory<>(props);
    }

    /** Метрики consumer'а (mq.consumer.*) — GatewayResilience (задачи 25/27, P5). */
    @Bean
    public ConsumerMetrics consumerMetrics(MeterRegistry registry) {
        return new ConsumerMetrics(registry, "payment-service");
    }

    /** Метрики продюсера (mq.producer.messages.sent) — KafkaPaymentEventPublisher (задача 19, P5). */
    @Bean
    public ProducerMetrics producerMetrics(MeterRegistry registry) {
        return new ProducerMetrics(registry, "payment-service");
    }
}
