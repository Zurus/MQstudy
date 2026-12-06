package com.example.mq.common.dlq;

import com.example.mq.common.metrics.RecoveryMetrics;
import com.example.mq.common.recovery.RecoveryController;
import com.example.mq.common.recovery.RecoveryStatusProvider;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;

import java.util.List;

/**
 * Этап 8C: общая Kafka-DLQ-поддержка (метрики + replay-контроллер),
 * подключается каждым Kafka-сервисом через {@code @Import} в его
 * KafkaConfig (сервисы не сканируют пакет common).
 *
 * <p>Создаётся ТОЛЬКО при {@code app.kafka.enabled=true}. Бёны DlqReplayer
 * (по одному на DLT-топик сервиса) каждый сервис объявляет сам в своём
 * KafkaConfig — common не знает, какие DLT-топики нужны конкретному сервису.
 *
 * <p>MeterRegistry: если сервис уже даёт реестр (actuator —
 * spring-boot-starter-actuator в kafka-режиме), берётся он; иначе —
 * SimpleMeterRegistry (метрики доступны через /internal/dlq/metrics).
 */
@Configuration
@ConditionalOnProperty(prefix = "app.kafka", name = "enabled", havingValue = "true")
public class KafkaDlqConfig {

    @Bean
    @ConditionalOnMissingBean(MeterRegistry.class)
    public MeterRegistry mqMeterRegistry() {
        return new SimpleMeterRegistry();
    }

    @Bean
    @ConditionalOnMissingBean
    public DlqMetrics dlqMetrics(MeterRegistry registry) {
        return new DlqMetrics(registry);
    }

    @Bean
    public DlqReplayController dlqReplayController(List<DlqReplayer> replayers,
                                                   DlqMetrics metrics) {
        return new DlqReplayController(replayers, metrics);
    }

    // ==================== Этап 8F: recovery ====================

    /** Метрики восстановления процесса (starts/uptime); создаётся раз на процесс. */
    @Bean
    @ConditionalOnMissingBean
    public RecoveryMetrics recoveryMetrics(MeterRegistry registry) {
        return new RecoveryMetrics(registry);
    }

    /**
     * Сводка восстановления GET /internal/recovery: процесс + размеры DLT
     * (DlqMetrics, если есть) + компоненты сервиса (RecoveryStatusProvider —
     * например outbox в order-service). Пустой список провайдеров допустим.
     */
    @Bean
    @ConditionalOnMissingBean
    public RecoveryController recoveryController(RecoveryMetrics recoveryMetrics,
                                                 ObjectProvider<DlqMetrics> dlqMetrics,
                                                 List<RecoveryStatusProvider> providers,
                                                 Environment environment) {
        return new RecoveryController(recoveryMetrics, dlqMetrics, providers, environment);
    }
}
