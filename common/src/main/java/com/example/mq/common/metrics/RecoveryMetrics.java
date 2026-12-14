package com.example.mq.common.metrics;

import io.micrometer.core.instrument.MeterRegistry;

import java.time.Instant;

/**
 * ЗАГЛУШКА (ветка learn, P5b): метрики процесса восстановления вырезаны —
 * вернутся в задаче 24.
 *
 * <p>Эталон (тег reference/v1.0):
 * <pre>git show reference/v1.0:common/src/main/java/com/example/mq/common/metrics/RecoveryMetrics.java</pre>
 *
 * <p>Было в эталоне: время старта процесса и uptime (gauge
 * {@code process.uptime.seconds}) для сводки GET /internal/recovery.
 *
 * <p>Заглушка сохраняет публичный API, startedAt() — время создания
 * экземпляра, uptimeSeconds() — 0.
 */
public class RecoveryMetrics {

    private final Instant startedAt = Instant.now();

    public RecoveryMetrics(MeterRegistry registry) {
        // заглушка: задача 24 — process.uptime.seconds
    }

    /** Когда процесс (сервис) стартовал. */
    public Instant startedAt() {
        return startedAt;
    }

    /** Uptime в секундах. */
    public long uptimeSeconds() {
        return 0;
    }
}
