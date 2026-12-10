package com.example.mq.order.events;

import com.example.mq.common.KafkaConstants;
import com.example.mq.common.MqProperties;
import com.example.mq.common.dlq.DlqMetrics;
import com.example.mq.common.dlq.DlqReplayer;
import com.example.mq.common.dlq.KafkaConsumerPipeline;
import com.example.mq.common.metrics.ConsumerMetrics;
import com.example.mq.common.metrics.KafkaLagSampler;
import com.example.mq.common.metrics.ProducerMetrics;
import com.example.mq.common.dlq.KafkaDlqConfig;
import com.example.mq.common.metrics.OutboxMetrics;
import com.example.mq.order.outbox.OrderEventSender;
import com.example.mq.order.outbox.OutboxProperties;
import com.example.mq.order.outbox.OutboxReplayer;
import com.example.mq.order.outbox.OutboxStatus;
import com.example.mq.order.persistence.OutboxEntryRepository;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.admin.NewTopic;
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
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.transaction.KafkaTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.HashMap;
import java.util.Map;
import java.util.Set;

/**
 * Kafka-настройки order-service (этап 5) — ТОЛЬКО при
 * {@code app.kafka.enabled=true} (профиль "kafka").
 *
 * <p>order-service — single source of truth для Kafka-топологии (аналог
 * RabbitTopology из common): KafkaAdmin создаёт топики:
 * <ul>
 *   <li>{@code orders.events} (3 партиции, key=orderId),</li>
 *   <li>{@code payments.events} (3 партиции, key=orderId),</li>
 *   <li>этап 8: {@code inventory.events} (3 партиции, key=orderId),</li>
 *   <li>DLT: {@code orders.events.dlt}, {@code payments.events.dlt},
 *       этап 8: {@code inventory.events.dlt} (1 партиция).</li>
 * </ul>
 * payment-service KafkaAdmin НЕ включает — не создаёт топики сам.
 *
 * <p>Consumer: ручное управление offset (enable.auto.commit=false,
 * AckMode.MANUAL) — см. KafkaConfig payment-service.
 */
@Configuration
@EnableKafka
@EnableScheduling // Этап 9: KafkaLagSampler (mq.consumer.lag) — @Scheduled-метод
@ConditionalOnProperty(prefix = "app.kafka", name = "enabled", havingValue = "true")
// Этап 7: MqProperties здесь, а не только в RabbitConfig — в Kafka-режиме
// RabbitConfig выключен, а MqProperties нужен и Kafka-publisher'у/relay'ю.
@EnableConfigurationProperties({MqProperties.class, OutboxProperties.class})
// Этап 8C: общая DLQ-поддержка (метрики + replay-контроллер из common);
// order-service — consumer для ДВУХ тописов (payments.events, inventory.events),
// поэтому два DlqReplayer'а (по одному на DLT-топик).
@Import(KafkaDlqConfig.class)
public class KafkaConfig {

    static final int EVENTS_PARTITIONS = 3;
    static final short REPLICATION = 1;

    /**
     * KafkaAdmin создаёт топики при старте: он собирает все бёны
     * {@link NewTopic} из контекста (single source of truth — здесь).
     */
    @Bean
    public KafkaAdmin kafkaAdmin(
            @Value("${spring.kafka.bootstrap-servers}") String bootstrapServers) {
        KafkaAdmin admin = new KafkaAdmin(Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers));
        // локальное изучение: брокер мог ещё подниматься — не роняем приложение
        admin.setFatalIfBrokerNotAvailable(false);
        return admin;
    }

    /** Топик событий заказа: 3 партиции, key = orderId. */
    @Bean
    public NewTopic ordersEventsTopic() {
        return new NewTopic(KafkaConstants.ORDERS_EVENTS_TOPIC, EVENTS_PARTITIONS, REPLICATION);
    }

    /** Топик событий платежа: 3 партиции, key = orderId. */
    @Bean
    public NewTopic paymentsEventsTopic() {
        return new NewTopic(KafkaConstants.PAYMENTS_EVENTS_TOPIC, EVENTS_PARTITIONS, REPLICATION);
    }

    /** DLT топик событий заказа (1 партиция, параллелизм не нужен). */
    @Bean
    public NewTopic ordersEventsDltTopic() {
        return new NewTopic(KafkaConstants.ORDERS_EVENTS_DLT, 1, REPLICATION);
    }

    /** DLT топик событий платежа (1 партиция, параллелизм не нужен). */
    @Bean
    public NewTopic paymentsEventsDltTopic() {
        return new NewTopic(KafkaConstants.PAYMENTS_EVENTS_DLT, 1, REPLICATION);
    }

    /** Этап 8: топик событий инвентаря (producer — inventory-service). */
    @Bean
    public NewTopic inventoryEventsTopic() {
        return new NewTopic(KafkaConstants.INVENTORY_EVENTS_TOPIC, EVENTS_PARTITIONS, REPLICATION);
    }

    /** Этап 8: DLT топика событий инвентаря (1 партиция). */
    @Bean
    public NewTopic inventoryEventsDltTopic() {
        return new NewTopic(KafkaConstants.INVENTORY_EVENTS_DLT, 1, REPLICATION);
    }

    @Bean
    public KafkaTemplate<String, String> kafkaTemplate(ProducerFactory<String, String> producerFactory) {
        return new KafkaTemplate<>(producerFactory);
    }

    /**
     * Producer: acks=all — запись подтверждена всеми влидерами/репликами.
     *
     * <p>Этап 13: idempotent producer (app.mq.producer.idempotent, по
     * умолчанию true) — enable.idempotence: внутренние retry'ы продюсера
     * (потерянный ack, переподключение) не создают дублей: брокер
     * дедуплицирует повторы по (producerId, partition, sequence).
     * Для идемпотентности принудительно: acks=all и
     * max.in.flight.requests.per.connection ≤ 5 (дефолт — ок).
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
        // Этап 13: retry'ы внутри delivery.timeout (при идемпотентности
        // дубли повторов отбрасывает брокер, поэтому retries может быть
        // большим; фактически ограничено delivery-timeout)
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
     * Этап 13: transactional outbox — менеджер Kafka-транзакций.
     *
     * <p>transactional.id генерируется на КАЖДУЮ транзакцию заново
     * (префикс + случайный суффикс, {@code setTransactionIdPrefix}): «зависшая»
     * транзакция упавшего инстанса не fence'ит новые (broker сам abort'ит её
     * по transaction.timeout.ms). Стабильный id на инстанс нужен для fencing
     * конкурентных продюсеров — у нас relay единственный писатель outbox
     * (один инстанс), так что не требуется.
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

    // ==================== Этап 8C: DLQ pipeline + replay ====================

    /** Этап 9: метрики consumer'а (mq.consumer.*) — один экземпляр на сервис. */
    @Bean
    public ConsumerMetrics consumerMetrics(MeterRegistry registry) {
        return new ConsumerMetrics(registry, "order-service");
    }

    /** Этап 10: метрики saga-компенсаций (mq.saga.compensations). */
    @Bean
    public com.example.mq.common.metrics.SagaMetrics sagaMetrics(MeterRegistry registry) {
        return new com.example.mq.common.metrics.SagaMetrics(registry, "order-service");
    }

    /** Этап 9: метрики продюсера (mq.producer.messages.sent). */
    @Bean
    public ProducerMetrics producerMetrics(MeterRegistry registry) {
        return new ProducerMetrics(registry, "order-service");
    }

    /**
     * Этап 9: лаг группы orders-group по payments.events (mq.consumer.lag —
     * «consumer за сколько миллисекунд позади head'а»). Reader-only клиент
     * KafkaLagSampler; работает только при включённом scheduling.
     */
    @Bean
    public KafkaLagSampler paymentsEventsLagSampler(
            @Value("${spring.kafka.bootstrap-servers}") String bootstrapServers,
            ConsumerMetrics metrics) {
        return new KafkaLagSampler(bootstrapServers, KafkaConstants.ORDERS_CONSUMER_GROUP,
                Set.of(KafkaConstants.PAYMENTS_EVENTS_TOPIC), metrics);
    }

    /** Этап 9: лаг группы orders-inventory-group по inventory.events. */
    @Bean
    public KafkaLagSampler inventoryEventsLagSampler(
            @Value("${spring.kafka.bootstrap-servers}") String bootstrapServers,
            ConsumerMetrics metrics) {
        return new KafkaLagSampler(bootstrapServers, KafkaConstants.ORDERS_INVENTORY_CONSUMER_GROUP,
                Set.of(KafkaConstants.INVENTORY_EVENTS_TOPIC), metrics);
    }

    /**
     * Одна общая линия обработки для всех listener'ов order-service.
     * ДLT-топик задаётся на каждом вызове pipeline.toDlt? Нет: pipeline
     * привязан к одному DLT, поэтому — два bean'а pipeline (по топикам),
     * listener берёт свой через имя.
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

    /** Инспекция/replay DLT payments.events.dlt. */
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

    /** Инспекция/replay DLT inventory.events.dlt. */
    @Bean(destroyMethod = "close")
    public DlqReplayer inventoryEventsDltReplayer(
            @Value("${spring.kafka.bootstrap-servers}") String bootstrapServers,
            KafkaTemplate<String, String> kafka,
            DlqMetrics metrics,
            ObjectMapper objectMapper,
            MqProperties properties) {
        return new DlqReplayer(bootstrapServers, KafkaConstants.INVENTORY_EVENTS_DLT, kafka,
                metrics, objectMapper, properties.getConfirmTimeout());
    }

    // ==================== Этап 8F: outbox recovery + replay ====================

    /**
     * Метрики восстановления outbox (mq.outbox.*): gauge'и pending/failed
     * регистрируются сразу — supplier ходит в БД при каждом scrape, и
     * «БД лежит» видно как null-значение метрики.
     */
    @Bean
    public OutboxMetrics outboxMetrics(MeterRegistry registry, OutboxEntryRepository outbox) {
        OutboxMetrics metrics = new OutboxMetrics(registry);
        metrics.registerLastPublishGauge();
        metrics.registerPendingGauge(() -> safeOutboxCount(outbox, OutboxStatus.PENDING));
        metrics.registerFailedGauge(() -> safeOutboxCount(outbox, OutboxStatus.FAILED));
        return metrics;
    }

    /**
     * Replay необработанных outbox-записей (POST /internal/outbox/replay).
     * Отдельный bean (не @Component) — чтобы зависимость от OutboxMetrics
     * была явно в Kafka-конфигурации; работает параллельно с relay
     * (гонка -> at-least-once -> идемпотентность consumer'а, этап 6).
     */
    @Bean
    public OutboxReplayer outboxReplayer(OutboxEntryRepository outbox,
                                         OrderEventSender sender,
                                         ObjectMapper objectMapper,
                                         OutboxProperties properties,
                                         OutboxMetrics outboxMetrics) {
        return new OutboxReplayer(outbox, sender, objectMapper, properties, outboxMetrics);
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
