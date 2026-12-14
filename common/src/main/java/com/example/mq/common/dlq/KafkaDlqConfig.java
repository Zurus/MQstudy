package com.example.mq.common.dlq;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;

/**
 * ЗАГЛУШКА (ветка learn, P4): общая DLQ-поддержка (REST /internal/dlq и
 * /internal/recovery, метрики recovery) вырезана — вернётся в задаче 28.
 *
 * <p>Эталон (тег reference/v1.0):
 * <pre>git show reference/v1.0:common/src/main/java/com/example/mq/common/dlq/KafkaDlqConfig.java</pre>
 *
 * <p>Подключается каждым Kafka-сервисом через {@code @Import} в его
 * KafkaConfig (задача 10).
 *
 * <p>Что сохранено: {@link #dlqMetrics} — нужен бёнам KafkaConsumerPipeline
 * в сервисах (бёны задач 10/14; класс pipeline пока заглушка, но бёны
 * собираются). {@link #mqMeterRegistry} — запасной MeterRegistry, когда
 * actuator-автонастройка не дала его.
 *
 * <p>Чего нет пока (было в эталоне): бёны {@code dlqReplayController}
 * ({@link DlqReplayController}, GET/POST /internal/dlq/...),
 * {@code recoveryMetrics} (com.example.mq.common.metrics.RecoveryMetrics) и
 * {@code recoveryController}
 * (com.example.mq.common.recovery.RecoveryController, GET /internal/recovery) — задача 28.
 */
@Configuration
@ConditionalOnProperty(prefix = "app.kafka", name = "enabled", havingValue = "true")
public class KafkaDlqConfig {

    @Bean
    @ConditionalOnMissingBean(MeterRegistry.class)
    public MeterRegistry mqMeterRegistry() {
        return new SimpleMeterRegistry();
    }

    /** Метрики DLT (mq.dlq.*) — нужен бёнам pipeline в сервисах. */
    @Bean
    @ConditionalOnMissingBean
    public DlqMetrics dlqMetrics(MeterRegistry registry) {
        return new DlqMetrics(registry);
    }
}
