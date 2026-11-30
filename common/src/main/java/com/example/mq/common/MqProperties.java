package com.example.mq.common;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.time.Duration;

/**
 * Общие настройки RabbitMQ-поведения сервисов (этап 3).
 *
 * <pre>
 * app:
 *   mq:
 *     retry:
 *       max-retries: 3      # сколько раз перепослать после первой неудачи
 *       backoff-base: 1s    # задержка: base * 2^attempt -> 1s, 2s, 4s
 *     confirm-timeout: 5s   # сколько ждать publisher confirm брокера
 * </pre>
 */
@ConfigurationProperties(prefix = "app.mq")
public class MqProperties {

    /** Таймаут ожидания publisher confirm (этап 3). */
    private Duration confirmTimeout = Duration.ofSeconds(5);

    private final Retry retry = new Retry();

    public Duration getConfirmTimeout() {
        return confirmTimeout;
    }

    public void setConfirmTimeout(Duration confirmTimeout) {
        this.confirmTimeout = confirmTimeout;
    }

    public Retry getRetry() {
        return retry;
    }

    public static class Retry {

        /** Сколько повторных доставок делать после первой неудачи. */
        private int maxRetries = 3;

        /** Базовая задержка; фактическая = base * 2^attempt (exponential backoff). */
        private Duration backoffBase = Duration.ofSeconds(1);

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

        /**
         * Задержка перед (attempt+1)-й доставкой, мс: base * 2^attempt.
         * attempt = уже сделанное число повторных попыток (0 => первая задержка = base).
         */
        public long backoffMillis(int attempt) {
            int shift = Math.max(0, Math.min(attempt, 20));
            return backoffBase.toMillis() << shift;
        }
    }
}
