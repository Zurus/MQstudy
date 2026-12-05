package com.example.mq.common.metrics;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.Tags;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Этап 8E: unit-тесты ConsumerMetrics — метрики backpressure/load:
 *
 *  - processing time (timer mq.consumer.process.time) пишется по каждому
 *    сообщению с тегами event-type и result;
 *  - lag (mq.consumer.lag) — gauge по topic-partition, totalLag() суммирует;
 *  - queue depth (mq.queue.depth) — gauge по очереди;
 *  - active consumers (mq.consumer.active) — gauge;
 *  - errors/retries — counters + rate-метрики (скользящее окно 60с):
 *    errorRatePerMinute/retryRatePerMinute растут после событий и видны
 *    сразу (не нужно ждать накопления totals).
 */
class ConsumerMetricsTest {

    private SimpleMeterRegistry registry;
    private ConsumerMetrics metrics;

    @BeforeEach
    void setUp() {
        registry = new SimpleMeterRegistry();
        metrics = new ConsumerMetrics(registry, "payment-service");
    }

    @Test
    void recordProcessing_writesTimerWithEventAndResultTags() {
        metrics.recordProcessing("OrderCreated", "success", Duration.ofMillis(250));
        metrics.recordProcessing("OrderCreated", "error", Duration.ofMillis(10));

        Timer ok = registry.get("mq.consumer.process.time")
                .tags("service", "payment-service", "event-type", "OrderCreated",
                        "result", "success")
                .timer();
        assertThat(ok.count()).isEqualTo(1);
        assertThat(ok.totalTime(TimeUnit.MILLISECONDS)).isEqualTo(250);

        Timer err = registry.get("mq.consumer.process.time")
                .tags("service", "payment-service", "event-type", "OrderCreated",
                        "result", "error")
                .timer();
        assertThat(err.count()).isEqualTo(1);
    }

    @Test
    void setLag_updatesGaugeAndReaders() {
        metrics.setLag("orders.events", 0, 42);
        metrics.setLag("orders.events", 1, 8);

        assertThat(metrics.lag("orders.events", 0)).isEqualTo(42);
        assertThat(metrics.lag("orders.events", 1)).isEqualTo(8);
        assertThat(metrics.totalLag()).isEqualTo(50);

        Gauge g = registry.find("mq.consumer.lag")
                .tags("topic", "orders.events", "partition", "0").gauge();
        assertThat(g).isNotNull();
        assertThat(g.value()).isEqualTo(42);
    }

    @Test
    void setLag_negativeIsClampedToZero() {
        // endOffset < committed (редкий рендерный артефакт после compaction)
        metrics.setLag("orders.events", 0, -5);
        assertThat(metrics.lag("orders.events", 0)).isZero();
        assertThat(metrics.totalLag()).isZero();
    }

    @Test
    void setQueueDepth_updatesGaugeAndReader() {
        metrics.setQueueDepth("payments.order-created", 17);

        assertThat(metrics.queueDepth("payments.order-created")).isEqualTo(17);
        Gauge g = registry.find("mq.queue.depth")
                .tags("queue", "payments.order-created").gauge();
        assertThat(g).isNotNull();
        assertThat(g.value()).isEqualTo(17);
    }

    @Test
    void setActiveConsumers_updatesGauge() {
        assertThat(metrics.activeConsumers()).isZero();

        metrics.setActiveConsumers(3);

        assertThat(metrics.activeConsumers()).isEqualTo(3);
        Gauge g = registry.find("mq.consumer.active").gauge();
        assertThat(g.value()).isEqualTo(3);
    }

    @Test
    void recordError_counterAndRateGrow() {
        assertThat(metrics.totalErrors()).isZero();
        assertThat(metrics.errorRatePerMinute()).isZero();

        metrics.recordError("RETRY_EXHAUSTED");
        metrics.recordError("SCHEMA_VIOLATION");

        // counter с типом причины (для Prometheus/группировки)
        Counter c = registry.get("mq.consumer.errors")
                .tags(Tags.of("service", "payment-service", "type", "RETRY_EXHAUSTED"))
                .counter();
        assertThat(c.count()).isEqualTo(1);

        assertThat(metrics.totalErrors()).isEqualTo(2);
        // rate — скользящее окно 60с: оба события «сейчас»
        assertThat(metrics.errorRatePerMinute()).isEqualTo(2);
        Gauge rate = registry.find("mq.consumer.error.rate").gauge();
        assertThat(rate.value()).isEqualTo(2);
    }

    @Test
    void recordRetry_counterAndRateGrow() {
        metrics.recordRetry();
        metrics.recordRetry();
        metrics.recordRetry();

        assertThat(registry.get("mq.consumer.retries")
                .tags("service", "payment-service").counter().count()).isEqualTo(3);
        assertThat(metrics.totalRetries()).isEqualTo(3);
        assertThat(metrics.retryRatePerMinute()).isEqualTo(3);
        assertThat(registry.find("mq.consumer.retry.rate").gauge().value()).isEqualTo(3);
    }

    @Test
    void errorAndRetryRates_areIndependent() {
        metrics.recordError("NON_RETRYABLE");
        metrics.recordRetry();

        assertThat(metrics.errorRatePerMinute()).isEqualTo(1);
        assertThat(metrics.retryRatePerMinute()).isEqualTo(1);
        // ошибки не попадают в retry-rate и наоборот
        assertThat(metrics.totalErrors()).isEqualTo(1);
        assertThat(metrics.totalRetries()).isEqualTo(1);
    }
}
