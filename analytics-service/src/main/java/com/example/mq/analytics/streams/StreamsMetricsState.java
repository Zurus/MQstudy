package com.example.mq.analytics.streams;

import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;

/**
 * Собственные счётчики topology (этап 16) — «что я видел», а не «что видел
 * Kafka»: input/output/late — в peek-узах topology, e2e-latency — при разборе
 * события. Встроенные метрики Streams (process-latency, record-lateness,
 * commit-ratio) мы НЕ дублируем — их отдаёт KafkaStreams.metrics().
 *
 * <p>Rate (записей/сек) считается по минутным бакетам за последние 60 с —
 * простое и честное для учебного сервиса.
 */
@Component
public class StreamsMetricsState {

    private static final long WINDOW_MS = 60_000;

    private final AtomicLong inputTotal = new AtomicLong();
    private final AtomicLong outputTotal = new AtomicLong();
    private final AtomicLong lateTotal = new AtomicLong();

    private final ConcurrentHashMap<Long, LongAdder> inputBuckets = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<Long, LongAdder> outputBuckets = new ConcurrentHashMap<>();

    private final LongAdder e2eLatencySumMs = new LongAdder();
    private final LongAdder e2eLatencyCount = new LongAdder();
    private final AtomicLong e2eWindowStartMs = new AtomicLong(System.currentTimeMillis());

    /** Входящая запись (peek на источнике). */
    public void onInput() {
        inputTotal.incrementAndGet();
        bucket(inputBuckets).increment();
    }

    /** Исходящая запись статистики (peek на каждом to-узе). */
    public void onOutput() {
        outputTotal.incrementAndGet();
        bucket(outputBuckets).increment();
    }

    /** Событие отправлено в late-топик (не попало в агрегаты). */
    public void onLate() {
        lateTotal.incrementAndGet();
    }

    /**
     * Обработано событие: e2e-latency = now - eventTime (event time из
     * occurredAt). Отрицательные значения (событие из «будущего» по
     * настенным часам) не считаем.
     */
    public void onRecordProcessed(long e2eLatencyMs) {
        if (e2eLatencyMs < 0) {
            return;
        }
        long now = System.currentTimeMillis();
        if (now - e2eWindowStartMs.get() > WINDOW_MS) {
            e2eLatencySumMs.reset();
            e2eLatencyCount.reset();
            e2eWindowStartMs.set(now);
        }
        e2eLatencySumMs.add(e2eLatencyMs);
        e2eLatencyCount.increment();
    }

    public long inputTotal() {
        return inputTotal.get();
    }

    public long outputTotal() {
        return outputTotal.get();
    }

    public long lateTotal() {
        return lateTotal.get();
    }

    /** Средний e2e latency за текущее 60-сек окно, мс (0 — пока пусто). */
    public double e2eLatencyAvgMs() {
        long count = e2eLatencyCount.sum();
        return count == 0 ? 0.0 : (double) e2eLatencySumMs.sum() / count;
    }

    public double inputRatePerSec() {
        return rate(inputBuckets);
    }

    public double outputRatePerSec() {
        return rate(outputBuckets);
    }

    private static long bucketMinute(long now) {
        return now - now % 60_000;
    }

    private LongAdder bucket(ConcurrentHashMap<Long, LongAdder> buckets) {
        return buckets.computeIfAbsent(bucketMinute(System.currentTimeMillis()), m -> new LongAdder());
    }

    /** Сумма за последний 60-сек бакет / 60 — записей в секунду. */
    private static double rate(ConcurrentHashMap<Long, LongAdder> buckets) {
        long now = System.currentTimeMillis();
        long minute = bucketMinute(now);
        long sum = 0;
        for (java.util.Map.Entry<Long, LongAdder> e : buckets.entrySet()) {
            if (e.getKey() < now - WINDOW_MS) {
                buckets.remove(e.getKey());
                continue;
            }
            if (e.getKey() == minute) {
                sum += e.getValue().sum();
            }
        }
        return sum / 60.0;
    }

    /** Снимок для /internal/analytics/metrics (счётчики + rate). */
    public Map<String, Object> snapshot() {
        java.util.LinkedHashMap<String, Object> m = new java.util.LinkedHashMap<>();
        m.put("inputTotal", inputTotal.get());
        m.put("inputRatePerSec", inputRatePerSec());
        m.put("outputTotal", outputTotal.get());
        m.put("outputRatePerSec", outputRatePerSec());
        m.put("lateTotal", lateTotal.get());
        m.put("e2eLatencyAvgMs", e2eLatencyAvgMs());
        return m;
    }
}
