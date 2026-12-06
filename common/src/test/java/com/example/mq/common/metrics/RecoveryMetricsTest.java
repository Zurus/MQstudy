package com.example.mq.common.metrics;

import com.example.mq.common.dlq.DlqMetrics;
import com.example.mq.common.dlq.DlqReplayer;
import com.example.mq.common.recovery.RecoveryController;
import com.example.mq.common.recovery.RecoveryStatusProvider;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.mock.env.MockEnvironment;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Unit-тесты recovery-метрик этапа 8F: RecoveryMetrics (starts/uptime),
 * OutboxMetrics (pending/failed/lastPublish/replay/publish.failures)
 * и сводка RecoveryController (GET /internal/recovery).
 */
class RecoveryMetricsTest {

    // ============================ RecoveryMetrics ============================

    @Test
    void recoveryMetrics_countsStartAndExposesUptime() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        long before = Instant.now().getEpochSecond();
        RecoveryMetrics metrics = new RecoveryMetrics(registry);

        Counter starts = registry.get("mq.recovery.starts").counter();
        assertThat(starts.count()).isEqualTo(1.0);

        Gauge uptime = registry.get("mq.recovery.uptime.seconds").gauge();
        assertThat(uptime.value()).isBetween(0.0, 60.0);

        assertThat(metrics.startedAt().getEpochSecond()).isGreaterThanOrEqualTo(before);
        assertThat(metrics.uptimeSeconds()).isBetween(0L, 60L);
    }

    @Test
    void recoveryMetrics_secondInstanceMeansNewProcessStart() {
        // каждый процесс создаёт свой инстанс -> counter считает 1 за жизнь;
        // «сколько было рестартов» видно по reset в мониторинге (см. джавадок)
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        new RecoveryMetrics(registry);
        new RecoveryMetrics(registry); // имитация «второго процесса на том же регистре»
        assertThat(registry.get("mq.recovery.starts").counter().count()).isEqualTo(2.0);
    }

    // ============================ OutboxMetrics ============================

    @Test
    void outboxMetrics_replayCounters() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        OutboxMetrics metrics = new OutboxMetrics(registry);

        metrics.recordReplayOperation();
        metrics.recordReplayOperation();
        metrics.recordReplayRecord();
        metrics.recordReplayFailure();

        assertThat(metrics.replayOperations()).isEqualTo(2);
        assertThat(metrics.replayRecords()).isEqualTo(1);
        assertThat(metrics.replayFailed()).isEqualTo(1);
        assertThat(registry.get("mq.outbox.replay.records").counter().count()).isEqualTo(1.0);
    }

    @Test
    void outboxMetrics_publishFailuresAndLastPublish() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        OutboxMetrics metrics = new OutboxMetrics(registry);

        assertThat(metrics.lastPublishAt()).isNull();
        metrics.recordPublishFailure();
        metrics.recordPublishFailure();
        assertThat(metrics.publishFailures()).isEqualTo(2);
        assertThat(registry.get("mq.outbox.publish.failures").counter().count()).isEqualTo(2.0);

        long before = Instant.now().getEpochSecond();
        metrics.recordPublishSuccess();
        assertThat(metrics.lastPublishAt()).isNotNull();
        assertThat(metrics.lastPublishAt().getEpochSecond()).isGreaterThanOrEqualTo(before);

        metrics.registerLastPublishGauge();
        Gauge gauge = registry.get("mq.outbox.last.publish.seconds").gauge();
        assertThat(gauge.value()).isGreaterThanOrEqualTo(before);
    }

    @Test
    void outboxMetrics_pendingAndFailedGauges_followSuppliersAndNullOnDbDown() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        OutboxMetrics metrics = new OutboxMetrics(registry);
        AtomicReference<Long> pendingRef = new AtomicReference<>(7L);
        AtomicLong failed = new AtomicLong(2);
        metrics.registerPendingGauge(pendingRef::get);
        metrics.registerFailedGauge(failed::get);

        assertThat(registry.get("mq.outbox.pending").gauge().value()).isEqualTo(7.0);
        assertThat(registry.get("mq.outbox.failed").gauge().value()).isEqualTo(2.0);

        pendingRef.set(0L);
        assertThat(registry.get("mq.outbox.pending").gauge().value()).isEqualTo(0.0);

        // «БД лежит» — supplier вернул null -> gauge без значения
        // (micrometer отдаёт NaN; actuator сериализует NaN как null в JSON).
        // gauge регистрируется один раз на запуск — supplier переключаем, а не
        // перегенерируем метрику (повторная регистрация игнорируется)
        pendingRef.set(null);
        Gauge noValue = registry.get("mq.outbox.pending").gauge();
        assertThat(Double.isNaN(noValue.value())).isTrue();
    }

    // ============================ RecoveryController ============================

    private static RecoveryStatusProvider outboxProvider() {
        return new RecoveryStatusProvider() {
            @Override
            public String name() {
                return "outbox";
            }

            @Override
            public Map<String, Object> status() {
                return Map.of("pending", 3, "failed", 1, "relayPaused", false);
            }
        };
    }

    @Test
    void recoveryController_summary_containsProcessDlqAndComponents() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        RecoveryMetrics recovery = new RecoveryMetrics(registry);
        DlqMetrics dlq = new DlqMetrics(registry);
        dlq.registerDlqSize("orders.events.dlt", () -> 5L);
        dlq.registerDlqSize("payments.events.dlt", () -> null); // брокер лежит
        dlq.registerDlqSize("inventory.events.dlt", () -> 0L);

        @SuppressWarnings("unchecked")
        ObjectProvider<DlqMetrics> provider = mock(ObjectProvider.class);
        when(provider.getIfAvailable()).thenReturn(dlq);

        MockEnvironment env = new MockEnvironment();
        env.setProperty("spring.application.name", "order-service");

        RecoveryController controller = new RecoveryController(recovery, provider,
                List.of(outboxProvider()), env);

        Map<String, Object> summary = controller.summary();

        assertThat(summary.get("service")).isEqualTo("order-service");
        assertThat(summary.get("startedAt")).isInstanceOf(String.class);
        assertThat((Long) summary.get("uptimeSeconds")).isGreaterThanOrEqualTo(0L);

        @SuppressWarnings("unchecked")
        Map<String, Long> dlqSizes = (Map<String, Long>) summary.get("dlq");
        assertThat(dlqSizes).containsEntry("orders.events.dlt", 5L);
        assertThat(dlqSizes).containsKey("payments.events.dlt"); // null — видно, что брокер/ДБ лежит
        assertThat(dlqSizes).containsEntry("inventory.events.dlt", 0L);

        @SuppressWarnings("unchecked")
        Map<String, Object> components = (Map<String, Object>) summary.get("components");
        assertThat(components).containsKey("outbox");
        @SuppressWarnings("unchecked")
        Map<String, Object> outbox = (Map<String, Object>) components.get("outbox");
        assertThat(outbox).containsEntry("pending", 3).containsEntry("failed", 1);
    }

    @Test
    void recoveryController_worksWithoutDlqAndWithoutProviders() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        RecoveryMetrics recovery = new RecoveryMetrics(registry);

        @SuppressWarnings("unchecked")
        ObjectProvider<DlqMetrics> provider = mock(ObjectProvider.class);
        when(provider.getIfAvailable()).thenReturn(null);

        RecoveryController controller = new RecoveryController(recovery, provider,
                List.of(), new MockEnvironment());

        Map<String, Object> summary = controller.summary();
        assertThat(summary).containsKey("service").containsKey("startedAt").containsKey("uptimeSeconds");
        assertThat(summary).doesNotContainKey("dlq");
        assertThat(summary).doesNotContainKey("components");
    }
}
