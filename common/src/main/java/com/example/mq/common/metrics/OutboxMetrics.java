package com.example.mq.common.metrics;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;

import java.time.Instant;
import java.util.function.Supplier;

/**
 * Этап 8F (recovery): метрики восстановления OUTBOX (order-service, Kafka-режим).
 *
 * <p>Outbox — главное «место, где живёт событие, пока брокер/relay не
 * доставили его». Метрики отвечают на вопросы оператора (см. RUNBOOK-8F):
 * <ul>
 *   <li>«скопилось ли что-то необработанное?» —
 *       {@code mq.outbox.pending} (gauge), {@code mq.outbox.failed} (gauge);</li>
 *   <li>«relay жив и публикует?» — {@code mq.outbox.last.publish.seconds}
 *       (gauge, epoch-секунды последнего успешного publish; 0 = ещё не
 *       публиковал) и {@code mq.outbox.publish.failures} (counter, неудачные
 *       публикации relay — рост при сбое брокера);</li>
 *   <li>«что сделал replay?» — {@code mq.outbox.replay.operations} /
 *       {@code mq.outbox.replay.records} / {@code mq.outbox.replay.failed}
 *       (counters: вызовов / опубликованных записей / упавших).</li>
 * </ul>
 *
 * <p>Gauge'и pending/failed сервис регистрирует сам
 * (у него есть доступ к репозиторию; common не знает таблицу outbox):
 * {@link #registerPendingGauge(Supplier)} / {@link #registerFailedGauge(Supplier)}.
 * Supplier вызывается на каждый scrape — если БД в этот момент недоступна,
 * supplier возвращает null и gauge временно «нет значения» (это и есть
 * сигнал «БД лежит»).
 */
public class OutboxMetrics {

    private final MeterRegistry registry;

    /** Epoch-секунды последнего успешного publish (0 = никогда). */
    private final java.util.concurrent.atomic.AtomicLong lastPublishEpochSeconds =
            new java.util.concurrent.atomic.AtomicLong(0);

    private final Counter replayOperations;
    private final Counter replayRecords;
    private final Counter replayFailed;
    private final Counter publishFailures;

    public OutboxMetrics(MeterRegistry registry) {
        this.registry = registry;
        this.replayOperations = Counter.builder("mq.outbox.replay.operations")
                .description("Outbox replay operations invoked (operator)")
                .register(registry);
        this.replayRecords = Counter.builder("mq.outbox.replay.records")
                .description("Outbox records republished during replay")
                .register(registry);
        this.replayFailed = Counter.builder("mq.outbox.replay.failed")
                .description("Outbox records that could not be republished")
                .register(registry);
        this.publishFailures = Counter.builder("mq.outbox.publish.failures")
                .description("Relay publish failures (broker did not confirm)")
                .register(registry);
    }

    // ============================ ЗАПИСЬ (relay / replayer) ============================

    /** Relay: публикация не подтверждена брокером (повтор с backoff/FAILED). */
    public void recordPublishFailure() {
        publishFailures.increment();
    }

    /** Relay или replayer: брокер подтвердил публикацию. */
    public void recordPublishSuccess() {
        lastPublishEpochSeconds.set(Instant.now().getEpochSecond());
    }

    /** Вызвана операция replay (POST /internal/outbox/replay). */
    public void recordReplayOperation() {
        replayOperations.increment();
    }

    /** Запись reпубликована из outbox в Kafka. */
    public void recordReplayRecord() {
        replayRecords.increment();
    }

    /** Запись не удалось reпубликовать (брокер/пайдлоад). */
    public void recordReplayFailure() {
        replayFailed.increment();
    }

    // ============================ GAUGE'И ============================

    /**
     * Регистрация gauge {@code mq.outbox.pending} (сколько записей ждёт
     * публикации). Supplier — запрос к БД; null = БД недоступна.
     */
    public void registerPendingGauge(Supplier<Long> pendingSupplier) {
        Gauge.builder("mq.outbox.pending", () -> {
            Long v = pendingSupplier.get();
            return v == null ? null : v.doubleValue();
        })
                .description("Outbox records waiting for publish (PENDING)")
                .register(registry);
    }

    /** Регистрация gauge {@code mq.outbox.failed} (FAILED-записей — требуют внимания). */
    public void registerFailedGauge(Supplier<Long> failedSupplier) {
        Gauge.builder("mq.outbox.failed", () -> {
            Long v = failedSupplier.get();
            return v == null ? null : v.doubleValue();
        })
                .description("Outbox records in FAILED state (need operator action)")
                .register(registry);
    }

    /**
     * Регистрация gauge {@code mq.outbox.last.publish.seconds}
     * (epoch-секунды последнего успешного publish).
     */
    public void registerLastPublishGauge() {
        Gauge.builder("mq.outbox.last.publish.seconds", lastPublishEpochSeconds,
                java.util.concurrent.atomic.AtomicLong::doubleValue)
                .description("Epoch seconds of the last successful outbox publish (0 = never)")
                .register(registry);
    }

    // ============================ ЧТЕНИЕ (REST /internal/outbox/status) ============================

    public long replayOperations() {
        return (long) replayOperations.count();
    }

    public long replayRecords() {
        return (long) replayRecords.count();
    }

    public long replayFailed() {
        return (long) replayFailed.count();
    }

    public long publishFailures() {
        return (long) publishFailures.count();
    }

    /** Момент последнего успешного publish (null — если публикаций не было). */
    public Instant lastPublishAt() {
        long epoch = lastPublishEpochSeconds.get();
        return epoch == 0 ? null : Instant.ofEpochSecond(epoch);
    }
}
