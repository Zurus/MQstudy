package com.example.mq.inventory.events;

import com.example.mq.common.KafkaConstants;
import com.example.mq.common.MqProperties;
import com.example.mq.common.dlq.DlqMetrics;
import com.example.mq.common.dlq.DlqReplayer;
import com.example.mq.common.dlq.KafkaConsumerPipeline;
import com.example.mq.common.dlq.KafkaDlqConfig;
import com.example.mq.common.metrics.ConsumerMetrics;
import com.example.mq.common.metrics.KafkaLagSampler;
import com.example.mq.common.metrics.ProducerMetrics;
import com.fasterxml.jackson.databind.ObjectMapper;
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
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.listener.ContainerProperties;

import java.util.HashMap;
import java.util.Map;
import java.util.Set;

import io.micrometer.core.instrument.MeterRegistry;

/**
 * Kafka-настройки inventory-service (этап 8, saga) — создаются ТОЛЬКО при
 * {@code app.kafka.enabled=true} (профиль "kafka").
 *
 * <p>inventory-service:
 * <ul>
 *   <li><b>consumer</b> — topic {@code payments.events} (consumer group
 *       {@code inventory-group}): PaymentCompleted -> резерв товара ->
 *       InventoryReserved/InventoryFailed (см.
 *       {@link KafkaPaymentsEventsListener});</li>
 *   <li><b>producer</b> — topic {@code inventory.events} (key = orderId,
 *       заголовок x-event-type): см. {@link KafkaInventoryEventPublisher}.</li>
 * </ul>
 *
 * <p>Ручное управление offset: {@code enable.auto.commit=false} +
 * {@code AckMode.MANUAL} — offset коммитится только после успешной
 * обработки (explicit ack в listener'е). Retry — bounded, в памяти
 * listener'а (app.mq.retry), затем DLT (payments.events.dlt) — см.
 * README «Этап 8: почему нет бесконечного retry».
 *
 * <p>Топики создаёт order-service (KafkaAdmin, single source of truth для
 * Kafka-топологии) — здесь NewTopic-бинёв нет, как и у payment-service.
 */
@Configuration
@EnableKafka
@EnableScheduling // Этап 9: KafkaLagSampler (mq.consumer.lag) — @Scheduled-метод
@ConditionalOnProperty(prefix = "app.kafka", name = "enabled", havingValue = "true")
// MqProperties регистрируется здесь, а не только в RabbitConfig: в Kafka-
// режиме RabbitConfig выключен, а MqProperties нужен Kafka-listener'у
// (in-memory retry) и publisher'у (acks=all, таймаут).
@EnableConfigurationProperties(MqProperties.class)
// Этап 8C: общая DLQ-поддержка (метрики + replay-контроллер из common);
// DlqReplayer для DLT этого сервиса — бён ниже.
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
    public org.springframework.kafka.config.KafkaListenerContainerFactory<?> kafkaListenerContainerFactory(
            ConsumerFactory<String, String> consumerFactory) {
        ConcurrentKafkaListenerContainerFactory<String, String> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory);
        // Ручной ack: коммит offset только явным Acknowledgment.acknowledge()
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL);
        return factory;
    }

    // ==================== Этап 8C: DLQ pipeline + replay ====================

    /** Этап 9: метрики consumer'а (mq.consumer.*) — один экземпляр на сервис. */
    @Bean
    public ConsumerMetrics consumerMetrics(MeterRegistry registry) {
        return new ConsumerMetrics(registry, "inventory-service");
    }

    /** Этап 9: метрики продюсера (mq.producer.messages.sent). */
    @Bean
    public ProducerMetrics producerMetrics(MeterRegistry registry) {
        return new ProducerMetrics(registry, "inventory-service");
    }

    /**
     * Этап 9: лаг группы inventory-group по payments.events (mq.consumer.lag).
     * Reader-only клиент KafkaLagSampler.
     */
    @Bean
    public KafkaLagSampler kafkaLagSampler(
            @Value("${spring.kafka.bootstrap-servers}") String bootstrapServers,
            ConsumerMetrics metrics) {
        return new KafkaLagSampler(bootstrapServers, KafkaConstants.INVENTORY_CONSUMER_GROUP,
                Set.of(KafkaConstants.PAYMENTS_EVENTS_TOPIC), metrics);
    }

    /**
     * Общая линия обработки Kafka-сообщения (poison/DLQ/bounded retry);
     * DLT — {@code payments.events.dlt} (единственный consumer inventory-
     * service читает payments.events).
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

    /** Инспекция/replay DLT payments.events.dlt (см. DlqReplayer). */
    @Bean(destroyMethod = "close")
    public DlqReplayer paymentsEventsDltReplayer(
            @Value("${spring.kafka.bootstrap-servers}") String bootstrapServers,
            KafkaTemplate<String, String> kafka,
            DlqMetrics metrics,
            ObjectMapper objectMapper,
            MqProperties properties) {
        return new DlqReplayer(bootstrapServers, KafkaConstants.PAYMENTS_EVENTS_DLT, kafka,
                metrics, objectMapper, properties.getConfirmTimeout());
    }
}
