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

    /** Этап 8C: поведение dead-letter path. */
    private final Dlt dlt = new Dlt();

    public Duration getConfirmTimeout() {
        return confirmTimeout;
    }

    public void setConfirmTimeout(Duration confirmTimeout) {
        this.confirmTimeout = confirmTimeout;
    }

    public Retry getRetry() {
        return retry;
    }

    public Dlt getDlt() {
        return dlt;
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

    /**
     * Этап 8C: dead-letter path. Если публикация В DLT сама падает (DLT-топик
     * недоступен), оригинал НЕ ack'ится и брокер доставит его ещё раз. Но это
     * нельзя повторять бесконечно — тогда одна запись заблокирует партицию
     * навсегда (head-of-line). Поэтому после {@code maxPublishFailures} неудачных
     * попыток отправить в DLT сообщение СБРАСЫВАЕТСЯ (ack + loud error log +
     * метрика dropped): партиция продолжает движение, инцидент виден по логам
     * и метрикам. Trade-off (потеря vs блокировка) — в README «Этап 8C».
     */
    public static class Dlt {

        /** Сколько раз можно неудачно пробовать отправить сообщение в DLT. */
        private int maxPublishFailures = 3;

        public int getMaxPublishFailures() {
            return maxPublishFailures;
        }

        public void setMaxPublishFailures(int maxPublishFailures) {
            this.maxPublishFailures = maxPublishFailures;
        }
    }
}
