package com.example.mq.common.metrics;

import io.micrometer.core.instrument.MeterRegistry;

import java.time.Instant;
import java.util.function.Supplier;

/**
 * ЗАГЛУШКА (ветка learn, P5b): метрики восстановления outbox вырезаны —
 * вернутся в задаче 24.
 *
 * <p>Эталон (тег reference/v1.0):
 * <pre>git show reference/v1.0:common/src/main/java/com/example/mq/common/metrics/OutboxMetrics.java</pre>
 *
 * <p>Было в эталоне: счётчики mq.outbox.publish.failures / replay.operations /
 * replay.records / replay.failed + gauge'и mq.outbox.pending / mq.outbox.failed /
 * mq.outbox.last-publish.at (супpliers ходили в БД при каждом scrape).
 *
 * <p>Заглушка сохраняет публичный API (бёны OutboxMetrics в KafkaConfig,
 * OutboxRelay, OutboxRecoveryStatus компилируются без изменений),
 * записи и gauge-регистрации — no-op, чтение — нулевые значения.
 */
public class OutboxMetrics {

    public OutboxMetrics(MeterRegistry registry) {
        // заглушка: задача 24 — счётчики mq.outbox.*
    }

    /** Непродублированная запись в outbox (рестарт посреди транзакции). */
    public void recordPublishFailure() {
        // заглушка: задача 24
    }

    /** Успешная публикация записи relay'ем. */
    public void recordPublishSuccess() {
        // заглушка: задача 24
    }

    /** Операция replay (один запрос /internal/outbox/replay). */
    public void recordReplayOperation() {
        // заглушка: задача 24
    }

    /** Одна запись, перепубликованная replay'ем. */
    public void recordReplayRecord() {
        // заглушка: задача 24
    }

    /** Запись, которую replay НЕ смог перепубликовать (остаётся FAILED). */
    public void recordReplayFailure() {
        // заглушка: задача 24
    }

    /** Gauge mq.outbox.pending: count PENDING (null, если БД недоступна). */
    public void registerPendingGauge(Supplier<Long> pendingSupplier) {
        // заглушка: задача 24
    }

    /** Gauge mq.outbox.failed: count FAILED (null, если БД недоступна). */
    public void registerFailedGauge(Supplier<Long> failedSupplier) {
        // заглушка: задача 24
    }

    /** Gauge mq.outbox.last-publish.at: время последней публикации (epoch-мс). */
    public void registerLastPublishGauge() {
        // заглушка: задача 24
    }

    /** Всего операций replay с запуска. */
    public long replayOperations() {
        return 0;
    }

    /** Всего записей, перепубликованных replay'ем. */
    public long replayRecords() {
        return 0;
    }

    /** Всего записей, не перепубликованных replay'ем. */
    public long replayFailed() {
        return 0;
    }

    /** Всего неудачных попыток публикации relay'ем. */
    public long publishFailures() {
        return 0;
    }

    /** Время последней успешной публикации (null, если relay ещё не публиковал). */
    public Instant lastPublishAt() {
        return null;
    }
}
