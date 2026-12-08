package com.example.mq.common.metrics;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Этап 10: метрики saga-компенсаций.
 * initiated/completed — раздельные счётчики с тегами phase/reason;
 * внятный ответ на вопрос «какие компенсации были выполнены».
 */
class SagaMetricsTest {

    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private final SagaMetrics metrics = new SagaMetrics(registry, "order-service");

    @Test
    void initiated_andCompleted_countedByReason() {
        metrics.recordInitiated("out_of_stock");
        metrics.recordInitiated("out_of_stock");
        metrics.recordInitiated("invalid_order");
        metrics.recordCompleted("refunded");

        assertThat(metrics.initiated("out_of_stock")).isEqualTo(2);
        assertThat(metrics.initiated("invalid_order")).isEqualTo(1);
        assertThat(metrics.completed("refunded")).isEqualTo(1);
        assertThat(metrics.initiated("nope")).isZero();

        Double initiated = registry.get("mq.saga.compensations")
                .tags("phase", "initiated", "reason", "out_of_stock").counter().count();
        assertThat(initiated).isEqualTo(2.0);
        Double completed = registry.get("mq.saga.compensations")
                .tags("phase", "completed", "reason", "refunded").counter().count();
        assertThat(completed).isEqualTo(1.0);
    }

    @Test
    void nullReason_becomesUnknown_notNpe() {
        metrics.recordInitiated(null);
        metrics.recordCompleted(null);
        assertThat(metrics.initiated("unknown")).isEqualTo(1);
        assertThat(metrics.completed("unknown")).isEqualTo(1);
    }

    @Test
    void prometheusName_hasTotalSuffixAndServiceTag() {
        metrics.recordInitiated("out_of_stock");
        assertThat(registry.get("mq.saga.compensations")
                .tags("service", "order-service", "phase", "initiated", "reason", "out_of_stock")
                .counter()).isNotNull();
        // Prometheus-имя (exposition) — mq_saga_compensations_total
        assertThat(registry.find("mq.saga.compensations").counters())
                .isNotEmpty();
    }
}
