package com.example.mq.payment.events;

import com.example.mq.common.KafkaConstants;
import com.example.mq.common.MqProperties;
import com.example.mq.common.dlq.DlqMetrics;
import com.example.mq.common.dlq.DlqReplayer;
import com.example.mq.common.dlq.KafkaConsumerPipeline;
import com.example.mq.common.dlq.KafkaDlqConfig;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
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
public class KafkaConfig {

    @Bean
    public KafkaTemplate<String, String> kafkaTemplate(ProducerFactory<String, String> producerFactory) {
        return new KafkaTemplate<>(producerFactory);
    }

    /** Producer: acks=all — запись подтверждена ВСЕМИ влидерами/репликами партиции. */
    @Bean
    public ProducerFactory<String, String> kafkaProducerFactory(
            @Value("${spring.kafka.bootstrap-servers}") String bootstrapServers) {
        Map<String, Object> props = new HashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.RETRIES_CONFIG, 5);
        props.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 10_000);
        return new DefaultKafkaProducerFactory<>(props);
    }

    @Bean
    public ConsumerFactory<String, String> kafkaConsumerFactory(
            @Value("${spring.kafka.bootstrap-servers}") String bootstrapServers) {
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

    /**
     * Общая линия обработки Kafka-сообщения (poison/DLQ/bounded retry) для
     * всех listener'ов payment-service; DLT — {@code orders.events.dlt}.
     */
    @Bean
    public KafkaConsumerPipeline kafkaConsumerPipeline(KafkaTemplate<String, String> kafka,
                                                       MqProperties properties,
                                                       DlqMetrics metrics) {
        return new KafkaConsumerPipeline(kafka, properties, metrics,
                KafkaConstants.ORDERS_EVENTS_DLT);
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
