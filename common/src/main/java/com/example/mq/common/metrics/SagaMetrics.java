package com.example.mq.common.metrics;

import io.micrometer.core.instrument.MeterRegistry;

import java.util.Map;

/**
 * ЗАГЛУШКА (ветка learn, P5b): метрики saga-компенсаций вырезаны —
 * вернутся в задаче 24.
 *
 * <p>Эталон (тег reference/v1.0):
 * <pre>git show reference/v1.0:common/src/main/java/com/example/mq/common/metrics/SagaMetrics.java</pre>
 *
 * <p>Было в эталоне: счётчики mq.saga.compensations.initiated / completed
 * (теги service, reason) + агрегированное чтение по reason и «pending»
 * (запущено, но ещё не завершено).
 *
 * <p>Заглушка сохраняет публичный API (бёны в KafkaConfig/RabbitConfig,
 * SagaRecoveryStatus компилируются без изменений), записи — no-op,
 * чтение — нулевые значения.
 */
public class SagaMetrics {

    public SagaMetrics(MeterRegistry registry, String service) {
        // заглушка: задача 24 — счётчики mq.saga.compensations.*
    }

    /** Запущена saga-компенсация (reason — причина, например NO_STOCK). */
    public void recordInitiated(String reason) {
        // заглушка: задача 24
    }

    /** Saga-компенсация завершена (reason — тот же, что при запуске). */
    public void recordCompleted(String reason) {
        // заглушка: задача 24
    }

    /** Запущено компенсаций с reason с запуска. */
    public long initiated(String reason) {
        return 0;
    }

    /** Завершено компенсаций с reason с запуска. */
    public long completed(String reason) {
        return 0;
    }

    /** initiated по reason (map reason -> count). */
    public Map<String, Long> initiatedByReason() {
        return Map.of();
    }

    /** completed по reason (map reason -> count). */
    public Map<String, Long> completedByReason() {
        return Map.of();
    }

    /** Всего запущено компенсаций с запуска (все reason). */
    public long initiatedTotal() {
        return 0;
    }

    /** Всего завершено компенсаций с запуска (все reason). */
    public long completedTotal() {
        return 0;
    }

    /** «Висящие» компенсации: запущено, но ещё не завершено. */
    public long pendingTotal() {
        return 0;
    }
}
