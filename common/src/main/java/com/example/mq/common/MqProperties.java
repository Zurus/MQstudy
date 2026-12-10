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

    /** Этап 8E: ограничение параллелизма consumer'ов (prefetch/concurrency/fetch). */
    private final Consumer consumer = new Consumer();

    /** Этап 8E: интервал периодической выборки метрик (lag, глубина очереди). */
    private final Metrics metrics = new Metrics();

    /** Этап 13: Kafka-продюсер (идемпотентность, retry, delivery timeout). */
    private final Producer producer = new Producer();

    /** Этап 14: rate limiting вызовов к зависимым сервисам (платёжный шлюз). */
    private final RateLimit rateLimit = new RateLimit();

    /** Этап 14: circuit breaker вокруг вызовов зависимого сервиса. */
    private final CircuitBreaker circuitBreaker = new CircuitBreaker();

    public MqProperties() {
    }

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

    public Consumer getConsumer() {
        return consumer;
    }

    public Metrics getMetrics() {
        return metrics;
    }

    public Producer getProducer() {
        return producer;
    }

    public RateLimit getRateLimit() {
        return rateLimit;
    }

    public CircuitBreaker getCircuitBreaker() {
        return circuitBreaker;
    }

    public static class Producer {

        /**
         * Этап 13: idempotent producer — включена ли идемпотентность
         * (ProducerConfig.enable.idempotence). По умолчанию ВКЛЮЧЕНА:
         * внутренние retry'ы продюсера после потерянного ack'а не создают
         * дублей — брокер дедуплицирует повторы по
         * (producerId, partition, sequence) внутри своего окна дедупликации.
         */
        private boolean idempotent = true;

        /**
         * Сколько раз продюсер повторяет отправку записи при ошибках
         * (ProducerConfig.retries). При идемпотентности дубли повторов
         * безопасно отбрасывает брокер, поэтому значение может быть большим;
         * фактическое окно ограничено deliveryTimeout.
         */
        private int retries = 100;

        /**
         * Сколько всего продюсер готов ждать доставку одной записи
         * (ProducerConfig.delivery.timeout.ms): первые retry + время
         * переподключения к брокеру. После истечения — ошибка, событие
         * остаётся в outbox и доедет через relay.
         */
        private Duration deliveryTimeout = Duration.ofSeconds(10);

        public boolean isIdempotent() {
            return idempotent;
        }

        public void setIdempotent(boolean idempotent) {
            this.idempotent = idempotent;
        }

        public int getRetries() {
            return retries;
        }

        public void setRetries(int retries) {
            this.retries = retries;
        }

        public Duration getDeliveryTimeout() {
            return deliveryTimeout;
        }

        public void setDeliveryTimeout(Duration deliveryTimeout) {
            this.deliveryTimeout = deliveryTimeout;
        }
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

    /**
     * Этап 8E: ограничение параллелизма consumer'ов — backpressure на уровне
     * клиента. Идеи (см. README «Этап 8E»):
     * <ul>
     *   <li>RabbitMQ: {@code prefetch} = basic.qos — сколько НЕПРОВЕРЕННЫХ
     *       (unacked) сообщений брокер даст ОДНОМУ consumer'у; параллельность
     *       = {@code concurrency}..{@code maxConcurrency} потоков;
     *       in-flight = prefetch × активные consumer'ы.</li>
     *   <li>Kafka: {@code concurrency} — поток-консумеров (НЕ БОЛЬШЕ число
     *       партиций — лишние будут простаивать); {@code maxPollRecords} —
     *       сколько записей за один poll; fetch-настройки регулируют, сколько
     *       брокер отдаёт за запрос (мелкие частые vs крупные редкие).</li>
     * </ul>
     */
    /**
     * Этап 14: rate limiting вызовов к зависимым сервисам (платёжный
     * шлюз, БД). Лимит стоит на стороне consumer'а: сообщения копятся
     * в брокере, а зависимость получает не более permits-per-second.
     */
    public static class RateLimit {
        /** Включён ли rate limiter (по умолчанию выключен — включается сервисами). */
        private boolean enabled = false;
        /** Средняя частота вызовов, permits/сек. */
        private double permitsPerSecond = 10;
        /** Пиковый выброс (ведро токенов): сколько вызовов подряд при полном ведре. */
        private int burstCapacity = 20;

        public boolean isEnabled() { return enabled; }
        public void setEnabled(boolean enabled) { this.enabled = enabled; }
        public double getPermitsPerSecond() { return permitsPerSecond; }
        public void setPermitsPerSecond(double permitsPerSecond) { this.permitsPerSecond = permitsPerSecond; }
        public int getBurstCapacity() { return burstCapacity; }
        public void setBurstCapacity(int burstCapacity) { this.burstCapacity = burstCapacity; }
    }

    /**
     * Этап 14: circuit breaker вокруг вызовов зависимого сервиса: после
     * порога сбоев в пределах окна — OPEN (fail fast, сервис не давим),
     * после openDuration — half-open-проба, успех — CLOSED.
     */
    public static class CircuitBreaker {
        /** Включён ли breaker (по умолчанию выключен — включается сервисами). */
        private boolean enabled = false;
        /** Имя breaker'а (метрики, лог). */
        private String name = "payment-gateway";
        /** Сколько сбоев в пределах failure-window открывает circuit. */
        private int failureThreshold = 5;
        /** Окно накопления сбоев. */
        private Duration failureWindow = Duration.ofSeconds(10);
        /** Как долго circuit остаётся OPEN перед half-open-пробой. */
        private Duration openDuration = Duration.ofSeconds(10);
        /** Сколько half-open-проб одновременно (1 — одна «разведка»). */
        private int halfOpenPermits = 1;

        public boolean isEnabled() { return enabled; }
        public void setEnabled(boolean enabled) { this.enabled = enabled; }
        public String getName() { return name; }
        public void setName(String name) { this.name = name; }
        public int getFailureThreshold() { return failureThreshold; }
        public void setFailureThreshold(int failureThreshold) { this.failureThreshold = failureThreshold; }
        public Duration getFailureWindow() { return failureWindow; }
        public void setFailureWindow(Duration failureWindow) { this.failureWindow = failureWindow; }
        public Duration getOpenDuration() { return openDuration; }
        public void setOpenDuration(Duration openDuration) { this.openDuration = openDuration; }
        public int getHalfOpenPermits() { return halfOpenPermits; }
        public void setHalfOpenPermits(int halfOpenPermits) { this.halfOpenPermits = halfOpenPermits; }
    }

    public static class Consumer {

        private final Rabbit rabbit = new Rabbit();
        private final Kafka kafka = new Kafka();

        public Rabbit getRabbit() {
            return rabbit;
        }

        public Kafka getKafka() {
            return kafka;
        }

        public static class Rabbit {

            /** basic.qos: максимум unacked-сообщений на consumer (backpressure). */
            private int prefetch = 10;

            /** Стартовое число потоков-consumer'ов (listener-контейнера). */
            private int concurrency = 1;

            /** Максимум потоков при росте нагрузки (Spring поднимает сам). */
            private int maxConcurrency = 2;

            public int getPrefetch() {
                return prefetch;
            }

            public void setPrefetch(int prefetch) {
                this.prefetch = prefetch;
            }

            public int getConcurrency() {
                return concurrency;
            }

            public void setConcurrency(int concurrency) {
                this.concurrency = concurrency;
            }

            public int getMaxConcurrency() {
                return maxConcurrency;
            }

            public void setMaxConcurrency(int maxConcurrency) {
                this.maxConcurrency = maxConcurrency;
            }
        }

        public static class Kafka {

            /**
             * Число потоков-консумеров контейнера. Должно быть ≤ числу
             * партиций топика: каждый поток получает свой набор партиций,
             * больше потоков — просто простаивающие consumer'ы.
             */
            private int concurrency = 2;

            /**
             * Максимум записей за один {@code poll()}. Меньше — чаще опрашиваем
             * (быстрее ack/redelivery, ниже p99 задержки), но больше системных
             * вызовов; больше — выше пиковая пропускная способность, но дольше
             * «держим» партицию между ack'ами.
             */
            private int maxPollRecords = 50;

            /**
             * Минимум байтов в ответе брокера. 1 — не ждать, отдавать сразу;
             * больше — брокер копит данные (эффективнее сеть, выше задержка).
             */
            private int fetchMinBytes = 1;

            /** Сколько ждать, пока наберётся fetch.min.bytes (мс). */
            private int fetchMaxWaitMs = 500;

            /** Максимум байтов на ПАРТИЦИЮ в одном fetch (дефолт 1MiB). */
            private int maxPartitionFetchBytes = 1024 * 1024;

            /**
             * Этап 13: ConsumerConfig.isolation.level. "read_uncommitted"
             * (по умолчанию) видит все записи, включая записи абортнутых
             * транзакций; "read_committed" — только записи закоммиченных
             * транзакций. read_committed нужен consumer'ам, которые читают
             * топики, куда пишет transactional outbox (этап 13): тогда события
             * одной «транзакции» (одного агрегата) становятся видимыми
             * атомарно, а записи абортнутых транзакций — невидимыми.
             */
            private String isolationLevel = "read_uncommitted";

            public int getConcurrency() {
                return concurrency;
            }

            public void setConcurrency(int concurrency) {
                this.concurrency = concurrency;
            }

            public int getMaxPollRecords() {
                return maxPollRecords;
            }

            public void setMaxPollRecords(int maxPollRecords) {
                this.maxPollRecords = maxPollRecords;
            }

            public int getFetchMinBytes() {
                return fetchMinBytes;
            }

            public void setFetchMinBytes(int fetchMinBytes) {
                this.fetchMinBytes = fetchMinBytes;
            }

            public int getFetchMaxWaitMs() {
                return fetchMaxWaitMs;
            }

            public void setFetchMaxWaitMs(int fetchMaxWaitMs) {
                this.fetchMaxWaitMs = fetchMaxWaitMs;
            }

            public int getMaxPartitionFetchBytes() {
                return maxPartitionFetchBytes;
            }

            public void setMaxPartitionFetchBytes(int maxPartitionFetchBytes) {
                this.maxPartitionFetchBytes = maxPartitionFetchBytes;
            }

            public String getIsolationLevel() {
                return isolationLevel;
            }

            public void setIsolationLevel(String isolationLevel) {
                this.isolationLevel = isolationLevel;
            }
        }
    }

    /** Этап 8E: периодические метрики (lag, глубина очереди, активные consumer'ы). */
    public static class Metrics {

        /** Интервал выборки lag/глубины очереди/активных consumer'ов. */
        private Duration samplerInterval = Duration.ofSeconds(15);

        public Duration getSamplerInterval() {
            return samplerInterval;
        }

        public void setSamplerInterval(Duration samplerInterval) {
            this.samplerInterval = samplerInterval;
        }
    }
}
