package com.example.mq.common.metrics;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;

import java.time.Duration;
import java.time.Instant;

/**
 * Этап 8F (recovery): метрики восстановления ПРОЦЕССА.
 *
 * <p>Смысл: оператору нужно видеть (1) жив ли процесс и с какого момента,
 * (2) что он пережил рестарт. Метрики:
 * <ul>
 *   <li>{@code mq.recovery.starts} (counter) — число стартов ЭТОГО процесса
 *       (всегда 1 за жизнь процесса; сигнал «процесс перезапустили» —
 *       сброс counter'а и сброс uptime при следующем scrape — так счётчик
 *       читается в Prometheus: counter reset);</li>
 *   <li>{@code mq.recovery.uptime.seconds} (gauge) — сколько секунд процесс
 *       работает СЕЙЧАС (растёт монотонно; возврат к 0 = рестарт).</li>
 * </ul>
 *
 * <p>Почему не «сколько всего рестартов было»: метрики живут в памяти
 * процесса и не переживают его падение — персистентный счётчик стартов
 * потребовал бы БД/внешнего хранилища (в учебном проекте не делаем).
 * Практический сигнал для оператора — pair (startedAt, uptime) из
 * {@code GET /internal/recovery} + uptime, который обнулился.
 *
 * <p>Бён создаётся раз на процесс (KafkaDlqConfig, Kafka-режим); конструктор
 * считает один «старт» — сам факт создания бёна означает, что процесс
 * стартовал (и поднимался Kafka-контекст).
 */
public class RecoveryMetrics {

    private final Instant startedAt;
    private final MeterRegistry registry;

    public RecoveryMetrics(MeterRegistry registry) {
        this.registry = registry;
        this.startedAt = Instant.now();
        Counter.builder("mq.recovery.starts")
                .description("Process start (1 per process lifetime; reset means restart)")
                .register(registry)
                .increment();
        Gauge.builder("mq.recovery.uptime.seconds", this::uptimeSeconds)
                .description("Seconds since the process started (reset to 0 on restart)")
                .register(registry);
    }

    /** Момент старта процесса (для GET /internal/recovery). */
    public Instant startedAt() {
        return startedAt;
    }

    /** Секунд с момента старта процесса (для GET /internal/recovery). */
    public long uptimeSeconds() {
        return Duration.between(startedAt, Instant.now()).getSeconds();
    }
}
