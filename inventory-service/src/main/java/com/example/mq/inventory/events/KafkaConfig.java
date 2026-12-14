package com.example.mq.inventory.events;

import com.example.mq.common.KafkaConstants;
import com.example.mq.common.MqProperties;
import com.example.mq.common.dlq.DlqMetrics;
import com.example.mq.common.dlq.KafkaConsumerPipeline;
import com.example.mq.common.dlq.KafkaDlqConfig;
import com.example.mq.common.metrics.ConsumerMetrics;
import com.example.mq.common.metrics.ProducerMetrics;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.KafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.listener.ContainerProperties;

import java.util.HashMap;
import java.util.Map;

/**
 * ЗАГЛУШКА (ветка learn, P4): Kafka-настройки inventory-service вырезаны —
 * вернутся в задачах 10/13/14 (Kafka) и 24–28 (надёжность Kafka-режима).
 *
 * <p>Эталон (тег reference/v1.0):
 * <pre>git show reference/v1.0:inventory-service/src/main/java/com/example/mq/inventory/events/KafkaConfig.java</pre>
 *
 * <p>inventory-service: consumer — payments.events (group
 * inventory-group, задача 12), producer — inventory.events (key =
 * orderId). Топики создаёт order-service (single source of truth) —
 * NewTopic-бёнов здесь нет, как и в эталоне.
 *
 * <p>Что сохранено (нужно сохранившимся до P5 компонентам):
 * <ul>
 *   <li>MqProperties + @Import(KafkaDlqConfig) — каркас Kafka-режима
 *       (задача 10);</li>
 *   <li>producer-инфраструктура (acks=all, idempotent) и ProducerMetrics —
 *       KafkaInventoryEventPublisher (задача 19, P5) публикует
 *       InventoryReserved/InventoryFailed в inventory.events через
 *       KafkaTemplate;</li>
 *   <li>consumer-инфраструктура (ручной offset: enable.auto.commit=false,
 *       AckMode.MANUAL — эталон задачи 13; read_committed — задача 13) —
 *       нужен KafkaPaymentsEventsListener (задача 19, P5);</li>
 *   <li>ConsumerMetrics + бён paymentsEventsPipeline — тот же
 *       KafkaPaymentsEventsListener; класс KafkaConsumerPipeline пока
 *       заглушка (задача 14), первый вызов process(...) бросит
 *       UnsupportedOperationException.</li>
 * </ul>
 *
 * <p>Чего нет пока (было в эталоне): KafkaLagSampler
 * paymentsEventsLagSampler (задача 26), DlqReplayer
 * paymentsEventsDltReplayer (задача 28).
 */
@Configuration
@EnableKafka // KafkaPaymentsEventsListener (задача 19, P5) — @KafkaListener
@ConditionalOnProperty(prefix = "app.kafka", name = "enabled", havingValue = "true")
// MqProperties регистрируется здесь, а не только в RabbitConfig: в Kafka-
// режиме RabbitConfig выключен, а MqProperties нужен listener'у
// (in-memory retry) и publisher'у (acks=all, таймаут).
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

    /**
     * Consumer: ручное управление offset (enable.auto.commit=false +
     * AckMode.MANUAL в container factory) — эталон задачи 13;
     * read_committed — задача 13. Нужен KafkaPaymentsEventsListener
     * (задача 19, P5).
     */
    @Bean
    public ConsumerFactory<String, String> kafkaConsumerFactory(
            @Value("${spring.kafka.bootstrap-servers}") String bootstrapServers,
            MqProperties properties) {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        // group id задаётся в @KafkaListener (groupId=INVENTORY_CONSUMER_GROUP)
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        // РУЧНОЕ управление offset: авто-коммит выключен
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        // Если закоммиченного offset ещё нет — читать с самого начала
        // (резервы не должны теряться из-за «пустого» старта)
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        // Retry-цикл listener'а спит до ~7s — не даём container решить,
        // что consumer «завис» и запустить rebalance (дефолт 300s не хватает)
        props.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, 600_000);
        // Этап 13: read_committed — только записи закоммиченных Kafka-транзакций
        // (вместе с transactional outbox; дефолт read_uncommitted)
        props.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG,
                properties.getConsumer().getKafka().getIsolationLevel());
        return new DefaultKafkaConsumerFactory<>(props);
    }

    @Bean
    public KafkaListenerContainerFactory<?> kafkaListenerContainerFactory(
            ConsumerFactory<String, String> consumerFactory) {
        ConcurrentKafkaListenerContainerFactory<String, String> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory);
        // Ручной ack: коммит offset только явным Acknowledgment.acknowledge()
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL);
        return factory;
    }

    /** Метрики consumer'а (mq.consumer.*) — бён pipeline (KafkaPaymentsEventsListener, задача 19, P5). */
    @Bean
    public ConsumerMetrics consumerMetrics(MeterRegistry registry) {
        return new ConsumerMetrics(registry, "inventory-service");
    }

    /** Метрики продюсера (mq.producer.messages.sent) — KafkaInventoryEventPublisher (задача 19, P5). */
    @Bean
    public ProducerMetrics producerMetrics(MeterRegistry registry) {
        return new ProducerMetrics(registry, "inventory-service");
    }

    /**
     * Общая линия обработки Kafka-сообщения (poison/DLQ/bounded retry);
     * DLT — payments.events.dlt (единственный consumer inventory-service
     * читает payments.events). Класс KafkaConsumerPipeline — заглушка
     * (задача 14): бён создаётся, первый вызов process(...) бросит
     * UnsupportedOperationException.
     */
    @Bean
    public KafkaConsumerPipeline kafkaConsumerPipeline(KafkaTemplate<String, String> kafka,
                                                       MqProperties properties,
                                                       DlqMetrics metrics,
                                                       ConsumerMetrics consumerMetrics,
                                                       ObjectMapper objectMapper) {
        // Этап 9: ConsumerMetrics — processing time + received/processed/errors
        return new KafkaConsumerPipeline(kafka, properties, metrics, consumerMetrics,
                KafkaConstants.PAYMENTS_EVENTS_DLT, objectMapper,
                // Этап 12: JSON Schema (локальный аналог Schema Registry)
                com.example.mq.common.contract.EventSchemaRegistry.defaultRegistry());
    }
}
