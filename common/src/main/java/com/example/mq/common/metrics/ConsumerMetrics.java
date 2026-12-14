package com.example.mq.common.metrics;

import io.micrometer.core.instrument.MeterRegistry;

import java.time.Duration;

/**
 * ЗАГЛУШКА (ветка learn, P5b): метрики consumer'ов вырезаны —
 * вернутся в задаче 24 (lag/backpressure — в задаче 26, throughput/e2e —
 * в задаче 14/25).
 *
 * <p>Эталон (тег reference/v1.0):
 * <pre>git show reference/v1.0:common/src/main/java/com/example/mq/common/metrics/ConsumerMetrics.java</pre>
 *
 * <p>Было в эталоне: таймер mq.consumer.process.time, gauge'и mq.consumer.lag /
 * mq.queue.depth / mq.consumer.active, счётчики mq.consumer.errors / retries /
 * messages.received / messages.processed, gauge'и error.rate / retry.rate /
 * throughput (скользящее окно 60с), таймеры mq.consumer.e2e.latency и
 * mq.consumer.rate-limit.wait.
 *
 * <p>Заглушка сохраняет публичный API (pipeline, listener'ы, sampler'ы,
 * GatewayResilience, бёны сервисов компилируются без изменений),
 * записи — no-op, чтение — нулевые значения.
 */
public class ConsumerMetrics {

    private final MeterRegistry registry;
    private final String service;

    public ConsumerMetrics(MeterRegistry registry, String service) {
        this.registry = registry;
        this.service = service;
    }

    /** Доступ к registry (тесты, отладка: чтение таймеров/счётчиков). */
    public MeterRegistry registry() {
        return registry;
    }

    // ============================ ЗАПИСЬ (линия обработки) ============================

    /** Получено сообщение (вход в обработку, до parse/handler). */
    public void recordReceived() {
        // заглушка: задача 24 — mq.consumer.messages.received
    }

    /** Исход обработки одного сообщения (success / duplicate / error). */
    public void recordProcessed(String outcome) {
        // заглушка: задача 24 — mq.consumer.processed
    }

    /** Время обработки одного сообщения (от получения до ack/DLT). */
    public void recordProcessing(String eventType, String result, Duration time) {
        // заглушка: задача 24 — mq.consumer.process.time
    }

    /** Ошибка обработки (уход в DLQ по любой причине, unexpected-сбой). */
    public void recordError(String type) {
        // заглушка: задача 24 — mq.consumer.errors
    }

    /** Повторная попытка обработки (in-memory retry или retry-очередь). */
    public void recordRetry() {
        // заглушка: задача 24 — mq.consumer.retries
    }

    // ============================ ЗАПИСЬ (sampler'ы, задача 26) ============================

    /** Consumer lag (Kafka): endOffset - committedOffset для партиции. */
    public void setLag(String topic, int partition, long lag) {
        // заглушка: задача 26 — gauge mq.consumer.lag
    }

    /** Глубина очереди (RabbitMQ): сколько ready-сообщений в очереди. */
    public void setQueueDepth(String queue, long depth) {
        // заглушка: задача 26 — gauge mq.queue.depth
    }

    /** Число активных consumer'ов (потоков / членов группы). */
    public void setActiveConsumers(int count) {
        // заглушка: задача 26 — gauge mq.consumer.active
    }

    // ============================ ЧТЕНИЕ (тесты, отладка) ============================

    /** Текущий lag по партиции (0, если sampler ещё не измерял). */
    public long lag(String topic, int partition) {
        return 0;
    }

    /** Суммарный lag по всем измеренным партициям. */
    public long totalLag() {
        return 0;
    }

    /** Глубина очереди (0, если ещё не измерялась). */
    public long queueDepth(String queue) {
        return 0;
    }

    /** Число активных consumer'ов. */
    public int activeConsumers() {
        return 0;
    }

    /** Всего ошибок с запуска (все типы). */
    public long totalErrors() {
        return 0;
    }

    /** Всего retry-попыток с запуска. */
    public long totalRetries() {
        return 0;
    }

    /** Ошибок в минуту по скользящему окну. */
    public double errorRatePerMinute() {
        return 0.0;
    }

    /** Retry-попыток в минуту по скользящему окну. */
    public double retryRatePerMinute() {
        return 0.0;
    }

    // ============================ throughput / e2e / resilience (этап 14) ============================

    /** Тик throughput после УСПЕШНОЙ обработки (msg/sec, окно 60с). */
    public void recordThroughputTick() {
        // заглушка: задача 24 — mq.consumer.throughput
    }

    /** Текущий throughput, msg/sec (скользящее окно 60с). */
    public double throughputPerSecond() {
        return 0.0;
    }

    /** End-to-end latency одного события (от occurredAt до обработки). */
    public void recordE2eLatency(String eventType, Duration latency) {
        // заглушка: задача 25 — mq.consumer.e2e.latency
    }

    /** Consumer ждал rate limiter {@code waitedMillis} мс. */
    public void recordRateLimitWait(long waitedMillis) {
        // заглушка: задача 24 — mq.consumer.rate-limit.wait
    }
}
