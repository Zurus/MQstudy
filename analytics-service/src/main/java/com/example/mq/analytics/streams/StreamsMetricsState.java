package com.example.mq.analytics.streams;

import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

/**
 * ЗАГЛУШКА (ветка learn, P5c): состояние метрик Streams вырезано —
 * вернётся в задаче 36 (input/output/late счётчики, e2e latency,
 * rates по 60s-окну).
 *
 * <p>Эталон (тег reference/v1.0):
 * <pre>git show reference/v1.0:analytics-service/src/main/java/com/example/mq/analytics/streams/StreamsMetricsState.java</pre>
 *
 * <p>Было в эталоне: счётчики input/output/late + rates по скользящему
 * 60s-окну (time-бакеты) + средний e2e latency (now - occurredAt,
 * отрицательные — не считаем); сюда пишут processor'ы топологии
 * (onInput/onOutput/onLate/onRecordProcessed), отсюда читают
 * gauge'и {@link StreamsMetrics}.
 *
 * <p>Заглушка сохраняет публичный API: записи — no-op, чтение —
 * нулевые значения, {@link #snapshot} — UnsupportedOperationException.
 */
public class StreamsMetricsState {

    private final AtomicLong inputTotal = new AtomicLong();
    private final AtomicLong outputTotal = new AtomicLong();
    private final AtomicLong lateTotal = new AtomicLong();

    /** Входящая запись (peek на источнике). */
    public void onInput() {
        // заглушка: задача 36 — inputTotal + 60s-бакет
    }

    /** Исходящая запись статистики (peek на каждом to-узе). */
    public void onOutput() {
        // заглушка: задача 36 — outputTotal + 60s-бакет
    }

    /** Событие отправлено в late-топик (не попало в агрегаты). */
    public void onLate() {
        // заглушка: задача 37 — lateTotal
    }

    /**
     * Обработано событие: e2e-latency = now - eventTime (event time из
     * occurredAt). Отрицательные значения не считаем.
     */
    public void onRecordProcessed(long e2eLatencyMs) {
        // заглушка: задача 36 — сумма/счётчик e2e latency по 60s-окну
    }

    /** Всего входящих событий (orders + payments). */
    public long inputTotal() {
        return 0;
    }

    /** Всего исходящих записей статистики. */
    public long outputTotal() {
        return 0;
    }

    /** Событий, ушедших в late-топик. */
    public long lateTotal() {
        return 0;
    }

    /** Средний e2e latency (мс), 60s окно. */
    public double e2eLatencyAvgMs() {
        return 0.0;
    }

    /** Входящие события, rec/s (60s окно). */
    public double inputRatePerSec() {
        return 0.0;
    }

    /** Исходящие записи статистики, rec/s (60s окно). */
    public double outputRatePerSec() {
        return 0.0;
    }

    /** Полная сводка для /internal/analytics/metrics. */
    public Map<String, Object> snapshot() {
        throw new UnsupportedOperationException(
                "задача 36: снимок метрик Streams (input/output/late, rates, e2e)");
    }
}
