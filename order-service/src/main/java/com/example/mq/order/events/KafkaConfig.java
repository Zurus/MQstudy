package com.example.mq.order.events;

import com.example.mq.common.KafkaConstants;
import com.example.mq.common.MqProperties;
import com.example.mq.common.dlq.DlqMetrics;
import com.example.mq.common.dlq.KafkaConsumerPipeline;
import com.example.mq.common.dlq.KafkaDlqConfig;
import com.example.mq.common.metrics.ConsumerMetrics;
import com.example.mq.common.metrics.OutboxMetrics;
import com.example.mq.order.outbox.OutboxProperties;
import com.example.mq.order.persistence.OutboxEntryRepository;
import com.example.mq.order.outbox.OutboxStatus;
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
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.KafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.transaction.KafkaTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.HashMap;
import java.util.Map;

/**
 * ЗАГЛУШКА (ветка learn, P4): Kafka-настройки order-service вырезаны —
 * вернутся в задачах 10–14 (Kafka) и 24–28 (надёжность Kafka-режима).
 *
 * <p>Эталон (тег reference/v1.0):
 * <pre>git show reference/v1.0:order-service/src/main/java/com/example/mq/order/events/KafkaConfig.java</pre>
 *
 * <p>order-service — single source of truth для Kafka-топологии (аналог
 * RabbitTopology из common): в эталоне KafkaAdmin создаёт топики
 * orders.events / payments.events / inventory.events (3 партиции,
 * key=orderId) + DLT (1 партиция) — задачи 10/11.
 *
 * <p>Что сохранено (нужно сохранившимся до P5 компонентам):
 * <ul>
 *   <li>MqProperties + OutboxProperties (см. KafkaModeContextSmokeTest),
 *       @Import(KafkaDlqConfig) — каркас Kafka-режима (задача 10);</li>
 *   <li>producer-инфраструктура (acks=all, idempotent, transactional.id-
 *       префикс) и Kafka-транзакции — OutboxRelay (задача 17, P5) ходит
 *       в брокер через KafkaTemplate + Optional TransactionTemplate
 *       (задача 30, P5);</li>
 *   <li>consumer-инфраструктура (ручной offset: enable.auto.commit=false,
 *       AckMode.MANUAL; read_committed — задача 13, эталон) — нужна
 *       saga-listener'ам (задача 19, P5: KafkaPaymentsEventsListener,
 *       KafkaInventoryEventsListener);</li>
 *   <li>бёны pipeline (paymentsEventsPipeline / inventoryEventsPipeline) —
 *       те же saga-listener'ы; класс KafkaConsumerPipeline пока заглушка
 *       (задача 14), сам вызов pipeline.process(...) бросит
 *       UnsupportedOperationException;</li>
 *   <li>OutboxMetrics — OutboxRelay + OutboxRecoveryStatus (задачи 17/28,
 *       P5); SagaMetrics — OrderService.</li>
 * </ul>
 *
 * <p>Чего нет пока (было в эталоне): KafkaAdmin + бёны NewTopic (задача
 * 11), ProducerMetrics (задача 10 — KafkaOrderEventPublisher пока
 * заглушка), KafkaLagSampler paymentsEventsLagSampler /
 * inventoryEventsLagSampler (задача 26), DlqReplayer'ы
 * paymentsEventsDltReplayer / inventoryEventsDltReplayer (задача 28),
 * OutboxReplayer outboxReplayer (задача 28).
 */
@Configuration
@EnableKafka
@EnableScheduling // OutboxRelay (задача 17, P5): @Scheduled-опрос outbox
@ConditionalOnProperty(prefix = "app.kafka", name = "enabled", havingValue = "true")
// Этап 7: MqProperties здесь, а не только в RabbitConfig — в Kafka-режиме
// RabbitConfig выключен, а MqProperties нужен и Kafka-publisher'у/relay'ю.
@EnableConfigurationProperties({MqProperties.class, OutboxProperties.class})
// Этап 8C: общая DLQ-поддержка из common (в эталоне — метрики + replay-
// контроллеры; в заглушке P4 — DlqMetrics/MeterRegistry, см. KafkaDlqConfig).
@Import(KafkaDlqConfig.class)
public class KafkaConfig {

    @Bean
    public KafkaTemplate<String, String> kafkaTemplate(ProducerFactory<String, String> producerFactory) {
        return new KafkaTemplate<>(producerFactory);
    }

    /**
     * Producer: acks=all — запись подтверждена всеми влидерами/репликами.
     *
     * <p>Эталон (задачи 10/13): idempotent producer (app.mq.producer.*),
     * max.block.ms=5000 (relay блокирует на send/ack),
     * setTransactionIdPrefix("order-outbox-") — transaction-capable фабрика.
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
        // Этап 7: relay блокирует на send/ack; без явного max.block.ms
        // KafkaException летел бы почти сразу при недоступном брокере.
        props.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 5000);
        DefaultKafkaProducerFactory<String, String> factory =
                new DefaultKafkaProducerFactory<>(props);
        // Этап 13: без transactional.id-префикса фабрика НЕ transaction-capable
        // (transactionCapable() == transactionIdPrefix != null), и
        // KafkaTransactionManager её не принимает. Префикс задаётся на фабрике
        // — менеджер подхватит его сам; суффикс (уникальная часть id) на
        // каждую транзакцию добавит фабрика (DefaultTransactionIdSuffixStrategy).
        factory.setTransactionIdPrefix("order-outbox-");
        return factory;
    }

    /**
     * Этап 13: transactional outbox — менеджер Kafka-транзакций
     * (задача 30, P5; нужен OutboxRelay через ObjectProvider).
     */
    @Bean
    public KafkaTransactionManager<String, String> kafkaTransactionManager(
            ProducerFactory<String, String> producerFactory) {
        return new KafkaTransactionManager<>(producerFactory);
    }

    /**
     * Этап 13: шаблон транзакции для OutboxRelay (Spring-транзакция поверх
     * KafkaTransactionManager; таймаут из app.outbox.transaction-timeout).
     */
    @Bean
    public TransactionTemplate kafkaTransactionTemplate(
            KafkaTransactionManager<String, String> transactionManager,
            OutboxProperties outboxProperties) {
        TransactionTemplate template = new TransactionTemplate(transactionManager);
        // таймаут транзакции, секунды (Spring API) — ограничивает, сколько
        // broker готов ждать commit; если транзакция «зависнет» — abort
        template.setTimeout((int) outboxProperties.getTransactionTimeout().toSeconds());
        return template;
    }

    /**
     * Consumer: ручное управление offset (enable.auto.commit=false +
     * AckMode.MANUAL в container factory) — эталон задачи 13; read_committed
     * — задача 13 (transactional outbox). Нужен saga-listener'ам (задача 19,
     * P5).
     */
    @Bean
    public ConsumerFactory<String, String> kafkaConsumerFactory(
            @Value("${spring.kafka.bootstrap-servers}") String bootstrapServers,
            MqProperties properties) {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        // group id задаётся в @KafkaListener (groupId=ORDERS_CONSUMER_GROUP)
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        // РУЧНОЕ управление offset: авто-коммит выключен
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        // если закоммиченного offset ещё нет — читать с самого начала
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        // Этап 13: read_committed — видеть только записи закоммиченных
        // Kafka-транзакций (нужно вместе с transactional outbox;
        // по умолчанию read_uncommitted)
        props.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG,
                properties.getConsumer().getKafka().getIsolationLevel());
        // listener-цикл retry спит до ~7s — не даём container запустить
        // rebalance из-за «зависшего» consumer'а
        props.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, 600_000);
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

    // ==================== DLQ pipeline (эталон: задачи 14/24) ====================

    /** Метрики consumer'а (mq.consumer.*) — один экземпляр на сервис; нужен бёнам pipeline. */
    @Bean
    public ConsumerMetrics consumerMetrics(MeterRegistry registry) {
        return new ConsumerMetrics(registry, "order-service");
    }

    /** Метрики saga-компенсаций (mq.saga.compensations) — OrderService. */
    @Bean
    public com.example.mq.common.metrics.SagaMetrics sagaMetrics(MeterRegistry registry) {
        return new com.example.mq.common.metrics.SagaMetrics(registry, "order-service");
    }

    /**
     * Одна общая линия обработки для всех listener'ов order-service: два
     * bean'а (по DLT-топикам), saga-listener'ы берут свой через @Qualifier
     * (задача 19, P5). Класс KafkaConsumerPipeline — заглушка (задача 14):
     * бён создаётся, первый вызов process/processVersioned бросит
     * UnsupportedOperationException.
     */
    @Bean
    public KafkaConsumerPipeline paymentsEventsPipeline(KafkaTemplate<String, String> kafka,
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

    @Bean
    public KafkaConsumerPipeline inventoryEventsPipeline(KafkaTemplate<String, String> kafka,
                                                         MqProperties properties,
                                                         DlqMetrics metrics,
                                                         ConsumerMetrics consumerMetrics,
                                                         ObjectMapper objectMapper) {
        return new KafkaConsumerPipeline(kafka, properties, metrics, consumerMetrics,
                KafkaConstants.INVENTORY_EVENTS_DLT, objectMapper,
                // Этап 12: JSON Schema (локальный аналог Schema Registry)
                com.example.mq.common.contract.EventSchemaRegistry.defaultRegistry());
    }

    // ==================== outbox (задачи 17/28, P5) ====================

    /**
     * Метрики восстановления outbox (mq.outbox.*): gauge'и pending/failed
     * регистрируются сразу — supplier ходит в БД при каждом scrape, и
     * «БД лежит» видно как null-значение метрики. Нужны OutboxRelay и
     * OutboxRecoveryStatus.
     */
    @Bean
    public OutboxMetrics outboxMetrics(MeterRegistry registry, OutboxEntryRepository outbox) {
        OutboxMetrics metrics = new OutboxMetrics(registry);
        metrics.registerLastPublishGauge();
        metrics.registerPendingGauge(() -> safeOutboxCount(outbox, OutboxStatus.PENDING));
        metrics.registerFailedGauge(() -> safeOutboxCount(outbox, OutboxStatus.FAILED));
        return metrics;
    }

    /** БД может быть недоступна в момент scrape — gauge возвращает null. */
    private static Long safeOutboxCount(OutboxEntryRepository outbox, OutboxStatus status) {
        try {
            return outbox.countByStatus(status);
        } catch (Exception e) {
            return null;
        }
    }
}
