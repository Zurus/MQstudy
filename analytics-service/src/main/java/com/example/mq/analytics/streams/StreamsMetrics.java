package com.example.mq.analytics.streams;

import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.Map;

/**
 * ЗАГЛУШКА (ветка learn, P5c): метрики Kafka Streams вырезаны —
 * вернутся в задаче 36 (gauge'и mq.streams.*, сэмплер changelog-топиков).
 *
 * <p>Эталон (тег reference/v1.0):
 * <pre>git show reference/v1.0:analytics-service/src/main/java/com/example/mq/analytics/streams/StreamsMetrics.java</pre>
 *
 * <p>Было в эталоне: gauge'и на {@link StreamsMetricsState}
 * (mq.streams.input.records/rate, output.records/rate, late.records,
 * e2e.latency.avg.ms) + mq.streams.commits.total /
 * mq.streams.commit.interval.ms (сэмплер: рост changelog-топиков —
 * KIP-217: {@code <appId>-<store>-changelog}) + mq.streams.state.entries
 * (размеры queryable store'ов).
 *
 * <p>Заглушка сохраняет публичный API (бёны, AnalyticsController
 * компилируются без изменений): bind/start/stop — no-op,
 * {@link #storeSizes}/{@link #snapshot} — UnsupportedOperationException.
 */
@Component
public class StreamsMetrics {

    private static final Logger log = LoggerFactory.getLogger(StreamsMetrics.class);

    private final MeterRegistry registry;
    private final StreamsMetricsState state;

    public StreamsMetrics(MeterRegistry registry, StreamsMetricsState state) {
        this.registry = registry;
        this.state = state;
    }

    /** Вызывается StreamsManager перед стартом сэмплера (разбивает цикл). */
    public void bind(StreamsManager manager) {
        // заглушка: задача 36
    }

    /** Запуск: регистрация gauge'ов + scheduled-сэмплер changelog. */
    public void start() {
        // заглушка: задача 36 — gauge'и mq.streams.* + сэмплер
        log.warn("заглушка (ветка learn, P5c): метрики Streams не регистрируются — задача 36");
    }

    public void stop() {
        // заглушка: сэмплер не запускался
    }

    /** Всего записей во всех state store (RocksDB). */
    public long stateEntriesTotal() {
        return 0;
    }

    /** Записей в каждом state store (queryable stores; неготовые — 0/нет). */
    public Map<String, Long> storeSizes() {
        throw new UnsupportedOperationException(
                "задача 36: размеры state store'ов (queryable stores)");
    }

    /** Полная сводка для /internal/analytics/metrics. */
    public Map<String, Object> snapshot() {
        throw new UnsupportedOperationException(
                "задача 36: снимок метрик Streams (gauge'и, changelog, stores)");
    }
}
