package com.example.mq.payment.events;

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
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import io.micrometer.core.instrument.MeterRegistry;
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
import org.springframework.scheduling.annotation.EnableScheduling;

import java.util.HashMap;
import java.util.Map;
import java.util.Set;

/**
 * Kafka-настройки payment-service (этап 5) — создаются ТОЛЬКО при
 * {@code app.kafka.enabled=true} (профиль "kafka" или явное свойство).
 *
 * <p>Ручное управление offset: {@code enable.auto.commit=false} +
 * {@link AckMode#MANUAL} — offset коммитится только после успешной
 * обработки (explicit ack в listener'е). При рестарте consumer продолжает
 * с последнего закоммиченного offset (см. README «Этап 5»).
 *
 * <p>JSON: key — orderId (String), value — JSON-строка события
 * (тот же ObjectMapper, что и для RabbitMQ-событий).
 */
@Configuration
@EnableKafka
@ConditionalOnProperty(prefix = "app.kafka", name = "enabled", havingValue = "true")
// MqProperties регистрируется здесь, а не только в RabbitConfig: в Kafka-
// режиме RabbitConfig выключен, а MqProperties нужен Kafka-listener'у
// (in-memory retry) и publisher'у (acks=all, таймаут).
@EnableConfigurationProperties(MqProperties.class)
// Этап 8C: общая DLQ-поддержка (метрики + replay-контроллер из common);
// DlqReplayer для DLT этого сервиса — бён ниже.
@Import(KafkaDlqConfig.class)
// Этап 8E: периодические метрики (lag/активные consumer'ы) — @Scheduled
// в KafkaLagSampler работает только при включённом scheduling.
@EnableScheduling
public class KafkaConfig {

    @Bean
    public KafkaTemplate<String, String> kafkaTemplate(ProducerFactory<String, String> producerFactory) {
        return new KafkaTemplate<>(producerFactory);
    }

    /**
     * Producer: acks=all — запись подтверждена ВСЕМИ влидерами/репликами.
     *
     * <p>Этап 13: idempotent producer (app.mq.producer.idempotent, по
     * умолчанию true) — enable.idempotence: внутренние retry'ы продюсера
     * (потерянный ack, переподключение) не создают дублей: брокер
     * дедуплицирует повторы по (producerId, partition, sequence).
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
        return new DefaultKafkaProducerFactory<>(props);
    }

    @Bean
    public ConsumerFactory<String, String> kafkaConsumerFactory(
            @Value("${spring.kafka.bootstrap-servers}") String bootstrapServers,
            MqProperties properties) {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        // group id задаётся в @KafkaListener (groupId=PAYMENTS_CONSUMER_GROUP)
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        // РУЧНОЕ управление offset: авто-коммит выключен
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        // Если закоммиченного offset ещё нет — читать с самого начала
        // (уведомления/платежи не должны теряться из-за «пустого» старта)
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        // Retry-цикл listener'а спит до ~7s — не даём container решить,
        // что consumer «завис» и запустить rebalance (дефолт 300s хватает)
        props.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, 600_000);

        // ==================== Этап 8E: ограничение параллелизма (backpressure) ====================
        // max.poll.records — сколько записей за один poll(): меньше — чаще
        // ack (lag растёт плавнее, ниже задержка подтверждения), больше —
        // выше пиковая производительность (app.mq.consumer.kafka.max-poll-records)
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG,
                properties.getConsumer().getKafka().getMaxPollRecords());
        // fetch-настройки: сколько брокер отдаёт за запрос. fetch.min.bytes=1
        // + fetch.max.wait.ms=500 — «не копим, отдавай сразу, но не чаще чем
        // раз в 500мс»: плавный поток без мелкой частоты запросов.
        // max.partition.fetch.bytes — потолок на партицию (1MiB).
        props.put(ConsumerConfig.FETCH_MIN_BYTES_CONFIG,
                properties.getConsumer().getKafka().getFetchMinBytes());
        props.put(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG,
                properties.getConsumer().getKafka().getFetchMaxWaitMs());
        props.put(ConsumerConfig.MAX_PARTITION_FETCH_BYTES_CONFIG,
                properties.getConsumer().getKafka().getMaxPartitionFetchBytes());
        // Этап 13: read_committed — видеть только записи закоммиченных
        // Kafka-транзакций (нужно вместе с transactional outbox;
        // по умолчанию read_uncommitted)
        props.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG,
                properties.getConsumer().getKafka().getIsolationLevel());
        return new DefaultKafkaConsumerFactory<>(props);
    }

    @Bean
    public KafkaListenerContainerFactory<?> kafkaListenerContainerFactory(
            ConsumerFactory<String, String> consumerFactory,
            MqProperties properties) {
        ConcurrentKafkaListenerContainerFactory<String, String> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory);
        // Ручной ack: коммит offset только явным Acknowledgment.acknowledge()
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL);
        // Этап 8E: параллелизм consumer = N потоков, каждый со своей партицией.
        // НЕ БОЛЬШЕ числа партиций (orders.events — 3): лишние потоки
        // останутся без работы (см. README «Этап 8E: как выбрать concurrency»)
        factory.setConcurrency(properties.getConsumer().getKafka().getConcurrency());
        return factory;
    }

    // ==================== Этап 8C: DLQ pipeline + replay ====================

    /**
     * Этап 8E: метрики производительности consumer'а payment-service
     * (processing time, error/retry rate; lag/active — через sampler ниже).
     * Тег service — имя сервиса (фиксирован на экземпляр).
     */
    @Bean
    public ConsumerMetrics consumerMetrics(MeterRegistry registry) {
        return new ConsumerMetrics(registry, "payment-service");
    }

    /** Этап 9: метрики продюсера (mq.producer.messages.sent). */
    @Bean
    public ProducerMetrics producerMetrics(MeterRegistry registry) {
        return new ProducerMetrics(registry, "payment-service");
    }

    /**
     * Этап 8E: выборка consumer lag (endOffset - committedOffset) и числа
     * активных consumer'ов группы payments-group; интервал —
     * app.mq.metrics.sampler-interval (дефолт 15s).
     */
    @Bean
    public KafkaLagSampler kafkaLagSampler(
            @Value("${spring.kafka.bootstrap-servers}") String bootstrapServers,
            ConsumerMetrics metrics) {
        return new KafkaLagSampler(bootstrapServers, KafkaConstants.PAYMENTS_CONSUMER_GROUP,
                Set.of(KafkaConstants.ORDERS_EVENTS_TOPIC), metrics);
    }

    /**
     * Общая линия обработки Kafka-сообщения (poison/DLQ/bounded retry) для
     * всех listener'ов payment-service; DLT — {@code orders.events.dlt}.
     * Этап 8E: передаём ConsumerMetrics — пайплайн пишет processing time
     * и error/retry rate.
     */
    @Bean
    public KafkaConsumerPipeline kafkaConsumerPipeline(KafkaTemplate<String, String> kafka,
                                                       MqProperties properties,
                                                       DlqMetrics metrics,
                                                       ConsumerMetrics consumerMetrics,
                                                       ObjectMapper objectMapper) {
        return new KafkaConsumerPipeline(kafka, properties, metrics, consumerMetrics,
                KafkaConstants.ORDERS_EVENTS_DLT, objectMapper,
                // Этап 12: JSON Schema (локальный аналог Schema Registry)
                com.example.mq.common.contract.EventSchemaRegistry.defaultRegistry());
    }

    /**
     * Инспекция/replay DLT (GET/POST /internal/dlq/orders.events.dlt[...]);
     * читает DLT одноразовой consumer group, replay — в исходный топик
     * (безопасен: consumer'ы идемпотентны по eventId, этапы 6/8B).
     */
    @Bean(destroyMethod = "close")
    public DlqReplayer ordersEventsDltReplayer(
            @Value("${spring.kafka.bootstrap-servers}") String bootstrapServers,
            KafkaTemplate<String, String> kafka,
            DlqMetrics metrics,
            ObjectMapper objectMapper,
            MqProperties properties) {
        return new DlqReplayer(bootstrapServers, KafkaConstants.ORDERS_EVENTS_DLT, kafka,
                metrics, objectMapper, properties.getConfirmTimeout());
    }
}
