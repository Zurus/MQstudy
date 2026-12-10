package com.example.mq.common.metrics;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tags;
import io.micrometer.core.instrument.Timer;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;

/**
 * Этап 8E: метрики производительности consumer'ов (backpressure/load):
 *
 * <ul>
 *   <li>{@code mq.consumer.process.time} (timer, теги service, event-type,
 *       result) — время обработки ОДНОГО сообщения от получения до ack/DLT
 *       (включая retry-задержки в пределах bounded retry). Сравнение с
 *       prefetch/max.poll.records показывает, сколько сообщений «в полёте»;</li>
 *   <li>{@code mq.consumer.lag} (gauge, теги service, topic, partition) —
 *       consumer lag в Kafka: endOffset - committedOffset (для Rabbit-
 *       сервиса метрика не создаётся — там глубина очереди);</li>
 *   <li>{@code mq.queue.depth} (gauge, теги service, queue) — глубина
 *       RabbitMQ-очереди (ready-сообщения) — аналог lag для AMQP;</li>
 *   <li>{@code mq.consumer.active} (gauge, тег service) — активные
 *       consumer'ы: потоки listener'а (RabbitMQ) или члены consumer group
 *       (Kafka, о группах, которые service-бён сам передаёт sampler'у);</li>
 *   <li>{@code mq.consumer.errors} (counter, теги service, type) — ошибки
 *       обработки по типам (причины DLQ, unexpected и т.п.);</li>
 *   <li>{@code mq.consumer.retries} (counter, тег service) — повторные
 *       попытки обработки (in-memory retry / перепубликация в retry-очередь);</li>
 *   <li>этап 9: {@code mq.consumer.messages.received} (counter, тег service)
 *       — получено сообщений (вход в обработку: pipeline для Kafka,
 *       listener'ы для RabbitMQ);</li>
 *   <li>этап 9: {@code mq.consumer.processed} (counter, теги service,
 *       outcome) — исходы обработки: success / duplicate / error (повтор
 *       eventId, которого идемпотентно проигнорировал сервис, — duplicate);
 *       вместе с received показывает «получено X, реально обработано Y»;</li>
 *   <li>{@code mq.consumer.error.rate} / {@code mq.consumer.retry.rate}
 *       (gauge, тег service) — частота (в мин^-1) по скользящему окну 60с:
 *       counters — «сколько всего», rate — «что происходит СЕЙЧАС»
 *       (спайк ошибок при сбое шлюза виден без ожидания накопления).</li>
 * </ul>
 *
 * <p>Гляу (lag/depth/active) заполняются периодическими sampler'ами
 * ({@link KafkaLagSampler} / {@link RabbitConsumerSampler}); таймеры и
 * счётчики — напрямую в линии обработки.
 *
 * <p>Экземпляр создаётся НА СЕРВИС (тег {@code service} фиксирован в
 * конструкторе) и передаётся в пайплайн/листеры/sampler'ы.
 */
public class ConsumerMetrics {

    /** Скользящее окно: 60 секунд по 1с-ячейкам. */
    private static final int WINDOW_SECONDS = 60;

    private final MeterRegistry registry;
    private final String service;

    /** lag по topic-partition — записывает sampler; gauge читает из неё. */
    private final Map<String, AtomicLong> lagHolders = new ConcurrentHashMap<>();
    private final Map<String, AtomicLong> depthHolders = new ConcurrentHashMap<>();
    private final AtomicInteger activeConsumers = new AtomicInteger(0);

    private final LongAdder errorEvents = new LongAdder();
    private final LongAdder retryEvents = new LongAdder();
    private final RateWindow errorWindow = new RateWindow();
    private final RateWindow retryWindow = new RateWindow();
    // Этап 14: throughput (msg/sec, скользящее 60s окно)
    private final RateWindow throughputWindow = new RateWindow();

    public ConsumerMetrics(MeterRegistry registry, String service) {
        this.registry = registry;
        this.service = service;
        Gauge.builder("mq.consumer.active", activeConsumers, AtomicInteger::doubleValue)
                .tags(Tags.of("service", service))
                .description("Active consumers (listener threads / group members)")
                .register(registry);
        Gauge.builder("mq.consumer.error.rate", () -> errorWindow.ratePerMinute())
                .tags(Tags.of("service", service))
                .description("Processing errors per minute (sliding 60s window)")
                .register(registry);
        Gauge.builder("mq.consumer.retry.rate", () -> retryWindow.ratePerMinute())
                .tags(Tags.of("service", service))
                .description("Retry attempts per minute (sliding 60s window)")
                .register(registry);
        Gauge.builder("mq.consumer.throughput", this::throughputPerSecond)
                .tags(Tags.of("service", service))
                .description("Processed events per second (sliding 60s window, success only)")
                .register(registry);
    }

    /** Доступ к registry (тесты, отладка: чтение таймеров/счётчиков). */
    public MeterRegistry registry() {
        return registry;
    }

    // ============================ ЗАПИСЬ (линия обработки) ============================

    /** Этап 9: получено сообщение (вход в обработку, до parse/handler). */
    public void recordReceived() {
        registry.counter("mq.consumer.messages.received", Tags.of("service", service)).increment();
    }

    /**
     * Этап 9: исход обработки одного сообщения.
     *
     * @param outcome success / duplicate / error (регистр — как в Grafana-
     *                dashboard; свободная строка: Prometheus-теги
     *                чувствительны к регистру)
     */
    public void recordProcessed(String outcome) {
        registry.counter("mq.consumer.processed",
                Tags.of("service", service, "outcome", outcome)).increment();
    }

    /** Время обработки одного сообщения (от получения до ack/DLT). */
    public void recordProcessing(String eventType, String result, Duration time) {
        Timer.builder("mq.consumer.process.time")
                .tags("service", service, "event-type", eventType, "result", result)
                .description("End-to-end processing time of one message (incl. in-memory retries)")
                .register(registry)
                .record(time);
    }

    /** Ошибка обработки (уход в DLQ по любой причине, unexpected-сбой). */
    public void recordError(String type) {
        registry.counter("mq.consumer.errors",
                Tags.of("service", service, "type", type)).increment();
        errorEvents.increment();
        errorWindow.tick();
    }

    /** Повторная попытка обработки (in-memory retry или retry-очередь). */
    public void recordRetry() {
        registry.counter("mq.consumer.retries", Tags.of("service", service)).increment();
        retryEvents.increment();
        retryWindow.tick();
    }

    // ============================ ЗАПИСЬ (sampler'ы) ============================

    /** Consumer lag (Kafka): endOffset - committedOffset для партиции. */
    public void setLag(String topic, int partition, long lag) {
        AtomicLong holder = lagHolders.computeIfAbsent(topic + "-" + partition, k -> {
            AtomicLong a = new AtomicLong(0L);
            Gauge.builder("mq.consumer.lag", a, AtomicLong::doubleValue)
                    .tags(Tags.of("service", service, "topic", topic,
                            "partition", String.valueOf(partition)))
                    .description("Consumer lag: log end offset - committed offset")
                    .register(registry);
            return a;
        });
        holder.set(Math.max(0, lag));
    }

    /** Глубина очереди (RabbitMQ): сколько ready-сообщений в очереди. */
    public void setQueueDepth(String queue, long depth) {
        AtomicLong holder = depthHolders.computeIfAbsent(queue, q -> {
            AtomicLong a = new AtomicLong(0L);
            Gauge.builder("mq.queue.depth", a, AtomicLong::doubleValue)
                    .tags(Tags.of("service", service, "queue", q))
                    .description("Ready messages in the RabbitMQ queue (AMQP backlog)")
                    .register(registry);
            return a;
        });
        holder.set(Math.max(0, depth));
    }

    /** Число активных consumer'ов (потоков / членов группы). */
    public void setActiveConsumers(int count) {
        activeConsumers.set(Math.max(0, count));
    }

    // ============================ ЧТЕНИЕ (тесты, отладка) ============================

    /** Текущий lag по партиции (0, если sampler ещё не измерял). */
    public long lag(String topic, int partition) {
        AtomicLong v = lagHolders.get(topic + "-" + partition);
        return v == null ? 0 : v.get();
    }

    /** Суммарный lag по всем измеренным партициям. */
    public long totalLag() {
        return lagHolders.values().stream().mapToLong(AtomicLong::get).sum();
    }

    /** Глубина очереди (0, если ещё не измерялась). */
    public long queueDepth(String queue) {
        AtomicLong v = depthHolders.get(queue);
        return v == null ? 0 : v.get();
    }

    public int activeConsumers() {
        return activeConsumers.get();
    }

    /** Всего ошибок с запуска (все типы). */
    public long totalErrors() {
        return errorEvents.sum();
    }

    /** Всего retry-попыток с запуска. */
    public long totalRetries() {
        return retryEvents.sum();
    }

    /** Ошибок в минуту по скользящему окну. */
    public double errorRatePerMinute() {
        return errorWindow.ratePerMinute();
    }

    // ============================ Этап 14: throughput / e2e / resilience ============================

    /**
     * Этап 14: тик throughput (msg/sec, скользящее окно 60s). Вызывается
     * после УСПЕШНОЙ обработки — метрика показывает, сколько событий
     * consumer реально проходит в секунду.
     */
    public void recordThroughputTick() {
        throughputWindow.tick();
    }

    /** Текущий throughput, msg/sec (скользящее окно 60s). */
    public double throughputPerSecond() {
        return throughputWindow.ratePerMinute() / 60.0;
    }

    /**
     * Этап 14: end-to-end latency одного события — от occurredAt в событии
     * (бизнес-факт в order-service) до обработки consumer'ом. Это «время,
     * которое клиент ждал результата». Теги динамические (event-type) —
     * берём timer из registry по ID (Micrometer дедуплицирует метры).
     */
    public void recordE2eLatency(String eventType, Duration latency) {
        Timer.builder("mq.consumer.e2e.latency")
                .tags("service", service, "event-type", eventType)
                .description("End-to-end latency: from event occurredAt to consumer processing")
                .register(registry)
                .record(latency);
    }

    /**
     * Этап 14: consumer ждал rate limiter {@code waitedMillis} мс. Рост
     * метрики — зависимость не успевает, backpressure активно работает.
     */
    public void recordRateLimitWait(long waitedMillis) {
        if (waitedMillis > 0) {
            Timer.builder("mq.consumer.rate-limit.wait")
                    .tags("service", service)
                    .description("Time consumer spent waiting for the rate limiter")
                    .register(registry)
                    .record(Duration.ofMillis(waitedMillis));
        }
    }

    /** Retry-попыток в минуту по скользящему окну. */
    public double retryRatePerMinute() {
        return retryWindow.ratePerMinute();
    }

    /**
     * Скользящее окно 60×1с: tick() кладёт событие в ячейку «сейчас»,
     * ratePerMinute() = сумма ячеек (окно уже 60 секунд). Без аллокаций,
     * thread-safe; для учебных метрик точность до 1с более чем достаточна.
     */
    static final class RateWindow {
        private final LongAdder[] buckets = new LongAdder[WINDOW_SECONDS];

        RateWindow() {
            for (int i = 0; i < WINDOW_SECONDS; i++) {
                buckets[i] = new LongAdder();
            }
        }

        void tick() {
            buckets[(int) (System.currentTimeMillis() / 1000 % WINDOW_SECONDS)].increment();
        }

        double ratePerMinute() {
            long total = 0;
            for (LongAdder b : buckets) {
                total += b.sum();
            }
            return (double) total;
        }
    }
}
