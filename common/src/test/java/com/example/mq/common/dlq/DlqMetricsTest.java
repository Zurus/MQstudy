package com.example.mq.common.dlq;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Unit-тесты DlqMetrics (этап 8C): счётчики DLQ/processed/replay/dropped
 * и расчёт error rate — без брокера (SimpleMeterRegistry).
 */
class DlqMetricsTest {

    private DlqMetrics metrics;
    private SimpleMeterRegistry registry;

    @BeforeEach
    void setUp() {
        registry = new SimpleMeterRegistry();
        metrics = new DlqMetrics(registry);
    }

    @Test
    void recordDlq_countsPerTopicAndReason() {
        metrics.recordDlq("orders.events.dlt", "INVALID_JSON");
        metrics.recordDlq("orders.events.dlt", "RETRY_EXHAUSTED");
        metrics.recordDlq("orders.events.dlt", "INVALID_JSON");
        metrics.recordDlq("payments.events.dlt", "INVALID_JSON");

        // сумма по всем причинам топика
        assertThat(metrics.dlqEvents("orders.events.dlt")).isEqualTo(3);
        assertThat(metrics.dlqEvents("payments.events.dlt")).isEqualTo(1);
        // в registry — отдельные серии по (topic, reason)
        assertThat(registry.get("mq.dlq.events")
                .tags("topic", "orders.events.dlt", "reason", "INVALID_JSON").counter().count())
                .isEqualTo(2.0);
        assertThat(registry.get("mq.dlq.events")
                .tags("topic", "orders.events.dlt", "reason", "RETRY_EXHAUSTED").counter().count())
                .isEqualTo(1.0);
    }

    @Test
    void recordProcessed_countsByOutcome() {
        metrics.recordProcessed("orders.events", DlqMetrics.Outcome.SUCCESS);
        metrics.recordProcessed("orders.events", DlqMetrics.Outcome.DUPLICATE);
        metrics.recordProcessed("orders.events", DlqMetrics.Outcome.DUPLICATE);
        metrics.recordProcessed("orders.events", DlqMetrics.Outcome.SKIPPED);

        assertThat(metrics.processedCount("orders.events", DlqMetrics.Outcome.SUCCESS)).isEqualTo(1);
        assertThat(metrics.processedCount("orders.events", DlqMetrics.Outcome.DUPLICATE)).isEqualTo(2);
        assertThat(metrics.processedCount("orders.events", DlqMetrics.Outcome.SKIPPED)).isEqualTo(1);
        assertThat(metrics.processedTotal("orders.events")).isEqualTo(4);
        assertThat(metrics.processedTotal("payments.events")).isZero();
    }

    @Test
    void replayAndDropped_counters() {
        metrics.recordReplayOperation();
        metrics.recordReplayMessage("orders.events.dlt");
        metrics.recordReplayMessage("orders.events.dlt");
        metrics.recordReplayMessage("orders.events.dlt");
        metrics.recordDropped("orders.events.dlt");

        assertThat(metrics.replayOperations()).isEqualTo(1);
        assertThat(metrics.replayMessages()).isEqualTo(3);
        assertThat(metrics.dropped("orders.events.dlt")).isEqualTo(1);
        assertThat(metrics.dropped("payments.events.dlt")).isZero();
        assertThat(registry.get("mq.replay.messages")
                .tags("topic", "orders.events.dlt").counter().count())
                .isEqualTo(3.0);
    }

    @Test
    void errorRate_isDlqShareOfProcessed() {
        // 8 успешно + 2 в DLT (из 10 принятых)
        for (int i = 0; i < 8; i++) {
            metrics.recordProcessed("orders.events", DlqMetrics.Outcome.SUCCESS);
        }
        metrics.recordProcessed("orders.events", DlqMetrics.Outcome.SKIPPED);
        metrics.recordProcessed("orders.events", DlqMetrics.Outcome.SKIPPED);
        metrics.recordDlq("orders.events.dlt", "INVALID_JSON");
        metrics.recordDlq("orders.events.dlt", "RETRY_EXHAUSTED");

        // 2 / 10 = 0.2000
        assertThat(metrics.errorRate("orders.events"))
                .isEqualByComparingTo(new BigDecimal("0.2000"));
        // ничего не принималось — 0 (без деления на ноль)
        assertThat(metrics.errorRate("payments.events")).isEqualByComparingTo(BigDecimal.ZERO);
    }

    @Test
    void dlqSize_readsFromSupplier() {
        // зарегистрирован — отдаёт текущее значение
        metrics.registerDlqSize("orders.events.dlt", () -> 7L);
        assertThat(metrics.dlqSize("orders.events.dlt")).isEqualTo(7L);
        // не зарегистрирован — null
        assertThat(metrics.dlqSize("payments.events.dlt")).isNull();
        // dlqSizes() — снимок всех зарегистрированных
        metrics.registerDlqSize("payments.events.dlt", () -> 3L);
        assertThat(metrics.dlqSizes())
                .containsEntry("orders.events.dlt", 7L)
                .containsEntry("payments.events.dlt", 3L);
        // supplier жив: gauge видит обновление
        java.util.concurrent.atomic.AtomicLong size = new java.util.concurrent.atomic.AtomicLong(7);
        metrics.registerDlqSize("inventory.events.dlt", size::get);
        size.set(42);
        assertThat(metrics.dlqSize("inventory.events.dlt")).isEqualTo(42L);
    }
}
