package com.example.mq.order.outbox;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.time.Duration;

/**
 * Этап 7 (transactional outbox): настройки relay.
 *
 * <pre>
 * app:
 *   outbox:
 *     poll-interval: 500  # как часто relay опрашивает таблицу (миллисекунды;
 *     # @Scheduled не понимает "500ms" — только миллисекунды или ISO-8601)
 *     batch-size: 10        # сколько записей relay обрабатывает за итерацию
 *     max-retries: 5        # попыток публикации, после которых запись FAILED
 *     backoff-base: 1s      # задержка = base * 2^attempt -> 1s, 2s, 4s, ...
 * </pre>
 */
@ConfigurationProperties(prefix = "app.outbox")
public class OutboxProperties {

    /** Интервал опроса таблицы outbox relay'ем. */
    private Duration pollInterval = Duration.ofMillis(500);

    /** Максимум записей за одну итерацию relay. */
    private int batchSize = 10;

    /** Сколько неудачных попыток публикации до FAILED. */
    private int maxRetries = 5;

    /** Базовая задержка; фактическая = base * 2^attempt (exponential backoff). */
    private Duration backoffBase = Duration.ofSeconds(1);

    public Duration getPollInterval() {
        return pollInterval;
    }

    public void setPollInterval(Duration pollInterval) {
        this.pollInterval = pollInterval;
    }

    public int getBatchSize() {
        return batchSize;
    }

    public void setBatchSize(int batchSize) {
        this.batchSize = batchSize;
    }

    public int getMaxRetries() {
        return maxRetries;
    }

    public void setMaxRetries(int maxRetries) {
        this.maxRetries = maxRetries;
    }

    public Duration getBackoffBase() {
        return backoffBase;
    }

    public void setBackoffBase(Duration backoffBase) {
        this.backoffBase = backoffBase;
    }

    /** Задержка перед (attempt+1)-й попыткой, мс: base * 2^attempt. */
    public long backoffMillis(int attempt) {
        int shift = Math.max(0, Math.min(attempt, 20));
        return backoffBase.toMillis() << shift;
    }
}
