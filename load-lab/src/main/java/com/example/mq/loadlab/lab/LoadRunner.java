package com.example.mq.loadlab.lab;

import com.example.mq.common.errors.TransientException;
import com.example.mq.common.metrics.ConsumerMetrics;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;

/**
 * Этап 14: движок нагрузочного сценария. Чистый Kafka (без Spring) —
 * чтобы лаборатория показывала МЕХАНИКУ, а не обвязку:
 *
 * <pre>
 *   producer ──(total событий)──> Kafka topic (N партиций)
 *                                     │
 *              ┌──────────────────────┼──────────────────────┐
 *          consumer-1             consumer-2             consumer-3
 *        (group member,        (group member,        (group member,
 *         ручной коммит,        ручной коммит,        ручной коммит,
 *         bounded retry)        bounded retry)        bounded retry)
 *              │
 *              v
 *        [rate limiter] -> [circuit breaker] -> «платёжный шлюз»
 *
 *   lag sampler: каждые lagSampleMs: endOffset - committedOffset
 * </pre>
 *
 * <p>Каждый обработанный заказ вызывает «шлюз» через
 * {@link GatewaySimulator} (rate limit + breaker + delay + сбои).
 * Business-идемпотентность — {@code seenEventIds}: повторная доставка
 * того же eventId НЕ создаёт второго business-эффекта (этап 6).
 *
 * <p>Красные флаги, которые ловят сценарии (см. IT и README):
 * <ul>
 *   <li>{@code lost > 0} — сообщения ПРОПАЛИ (ни обработаны, ни в DLQ);</li>
 *   <li>{@code uniqueEffects != produced} (при dlt == 0) — дубли-эффекты
 *       или потеря при redelivery — идемпотентность не сработала;</li>
 *   <li>{@code endLag != 0} — backlog не рассосался;</li>
 *   <li>gatewayCalls заметно больше необходимого — breaker/лимитер не
 *       защитили зависимость.</li>
 * </ul>
 */
public class LoadRunner {

    private static final Logger log = LoggerFactory.getLogger(LoadRunner.class);

    /** Bounded retry внутри consumer'а: 4 попытки, backoff 200/400/800 мс. */
    private static final int MAX_ATTEMPTS = 4;
    private static final long[] RETRY_BACKOFF_MS = {200, 400, 800};

    /** Общий timeout сценария (учебные объёмы — всегда достаточно). */
    private static final long SCENARIO_TIMEOUT_MS = 180_000;

    private final ObjectMapper json = new ObjectMapper();

    /**
     * Запустить сценарий до конца (все события обработаны или в DLQ,
     * lag = 0) и вернуть итог.
     */
    public LoadScenarioOutcome run(LoadScenarioConfig cfg) throws Exception {
        long startNanos = System.nanoTime();

        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        ConsumerMetrics metrics = new ConsumerMetrics(registry, "load-lab");

        createTopic(cfg);
        produceAll(cfg);

        GatewaySimulator gateway = new GatewaySimulator(cfg);
        SharedState st = new SharedState();
        AtomicBoolean stop = new AtomicBoolean(false);
        AtomicBoolean done = new AtomicBoolean(false);

        // 1) sampler lag: endOffset - committedOffset по каждой партиции
        Thread sampler = startLagSampler(cfg, st, done, metrics);

        // 2) consumer group: N потоков-«членов» (или один с crash-restart)
        List<Thread> members = new ArrayList<>();
        if (cfg.crashAfter() > 0) {
            if (cfg.consumers() != 1) {
                throw new IllegalArgumentException(
                        "crashAfter поддерживается только для consumers=1 (лаборная упрощёнка)");
            }
            MemberThread first = startMember(cfg, "member-1", st, gateway, stop, metrics,
                    new CountDownLatch(1), true);
            members.add(first);
            // ждём «краш» первого consumer'а, затем — замена в той же группе
            if (first.crashLatchAwait()) {
                log.info("[{}] consumer-1 crashed after {} records (партия без коммита) — "
                        + "запускаем member-2 в той же consumer group", cfg.name(), cfg.crashAfter());
                sleep(1500); // ребаланс
                members.add(startMember(cfg, "member-2", st, gateway, stop, metrics, null, false));
            }
        } else {
            for (int i = 0; i < cfg.consumers(); i++) {
                members.add(startMember(cfg, "member-" + (i + 1), st, gateway, stop, metrics,
                        null, false));
            }
        }

        // 3) ждём завершения: всё обработано (уникально + DLQ) и backlog рассосался
        long deadline = System.currentTimeMillis() + SCENARIO_TIMEOUT_MS;
        while (System.currentTimeMillis() < deadline
                && st.uniqueEffects.sum() + st.dlt.sum() < cfg.total()) {
            sleep(100);
        }
        // даём sampler'у несколько финальных измерений (endLag -> 0)
        Thread.sleep(cfg.lagSampleMs() * 5);

        stop.set(true);
        done.set(true);
        for (Thread t : members) {
            t.join(10_000);
        }
        sampler.join(5000);

        LoadScenarioOutcome outcome = buildOutcome(cfg, st, gateway, metrics,
                Duration.ofNanos(System.nanoTime() - startNanos).toMillis());
        log.info("\n{}", outcome.summary());
        return outcome;
    }

    // ============================ producer ============================

    /**
     * Публикация всего потока. Явный partition (i % partitions) — чтобы
     * сценарии с балансом consumer'ов были детерминированными (каждая
     * партиция получает ровно total/partitions записей).
     */
    private void produceAll(LoadScenarioConfig cfg) throws Exception {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, cfg.bootstrap());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            List<Future<?>> futures = new ArrayList<>();
            Instant now = Instant.now();
            for (long i = 0; i < cfg.total(); i++) {
                int partition = (int) (i % cfg.partitions());
                String key = "order-" + (i % 1000);
                String value = String.format(
                        "{\"eventId\":\"%s-%d\",\"occurredAt\":\"%s\"}", cfg.name(), i, now);
                futures.add(producer.send(
                        new ProducerRecord<>(cfg.topic(), partition, key, value)));
            }
            producer.flush();
            for (Future<?> f : futures) {
                f.get(30, TimeUnit.SECONDS);
            }
        }
        log.info("[{}] produced {} records into {} (partitions={})",
                cfg.name(), cfg.total(), cfg.topic(), cfg.partitions());
    }

    private void createTopic(LoadScenarioConfig cfg) throws Exception {
        Properties props = new Properties();
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, cfg.bootstrap());
        try (Admin admin = Admin.create(props)) {
            try {
                admin.createTopics(List.of(
                        new NewTopic(cfg.topic(), cfg.partitions(), (short) 1)))
                        .all().get(10, TimeUnit.SECONDS);
            } catch (ExecutionException e) {
                if (!(e.getCause() instanceof TopicExistsException)) {
                    throw e;
                }
            }
        }
    }

    // ============================ consumer group ============================

    /**
     * Один «член» consumer group: свой KafkaConsumer, ручные коммиты,
     * bounded retry. При {@code crashAfter} consumer закрывается БЕЗ
     * коммита текущей партии (имитация краха процесса) — партия будет
     * доставлена повторно (at-least-once).
     */
    private MemberThread startMember(LoadScenarioConfig cfg, String memberId,
                                     SharedState st, GatewaySimulator gateway,
                                     AtomicBoolean stop, ConsumerMetrics metrics,
                                     CountDownLatch crashLatch, boolean trackCrash) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, cfg.bootstrap());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, cfg.group());
        props.put(ConsumerConfig.CLIENT_ID_CONFIG, memberId);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, cfg.maxPollRecords());

        MemberThread t = new MemberThread(cfg, memberId, st, gateway, stop, metrics,
                crashLatch, trackCrash, props, json);
        t.start();
        return t;
    }

    /** Consumer-поток с «крахом»: обработал crashAfter записей — закрылся без коммита. */
    private static final class MemberThread extends Thread {
        final LoadScenarioConfig cfg;
        final String memberId;
        final SharedState st;
        final GatewaySimulator gateway;
        final AtomicBoolean stop;
        final ConsumerMetrics metrics;
        final CountDownLatch crashLatch;
        final Properties props;
        final ObjectMapper json;

        MemberThread(LoadScenarioConfig cfg, String memberId, SharedState st,
                     GatewaySimulator gateway, AtomicBoolean stop, ConsumerMetrics metrics,
                     CountDownLatch crashLatch, boolean trackCrash, Properties props,
                     ObjectMapper json) {
            super(memberId);
            this.cfg = cfg;
            this.memberId = memberId;
            this.st = st;
            this.gateway = gateway;
            this.stop = stop;
            this.metrics = metrics;
            this.crashLatch = trackCrash ? crashLatch : null;
            this.props = props;
            this.json = json;
            setDaemon(true);
        }

        boolean crashLatchAwait() throws InterruptedException {
            return crashLatch != null && crashLatch.await(120, TimeUnit.SECONDS);
        }

        @Override
        public void run() {
            try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
                consumer.subscribe(List.of(cfg.topic()));
                log.info("[{}] {} joined group {} (waiting for rebalance...)",
                        cfg.name(), memberId, cfg.group());
                int processed = 0;
                boolean crashed = false;
                while (!stop.get() && !crashed) {
                    ConsumerRecords<String, String> recs = consumer.poll(Duration.ofMillis(200));
                    if (recs.isEmpty()) {
                        continue;
                    }
                    boolean commitThisBatch = true;
                    for (ConsumerRecord<String, String> rec : recs) {
                        processOne(rec);
                        processed++;
                        st.perMember.computeIfAbsent(memberId, k -> new LongAdder()).increment();
                        if (cfg.crashAfter() > 0 && processed == cfg.crashAfter()) {
                            // КРАШ: закрываемся БЕЗ commitSync — текущая партия
                            // будет доставлена заново после рестарта (at-least-once)
                            crashed = true;
                            log.warn("[{}] {} CRASH after {} records (batch left uncommitted)",
                                    cfg.name(), memberId, processed);
                            break;
                        }
                    }
                    if (commitThisBatch) {
                        consumer.commitSync();
                    }
                }
            }
            if (crashLatch != null) {
                crashLatch.countDown();
            }
        }

        /** Обработка одного заказа (общая логика — в LoadRunner). */
        private void processOne(ConsumerRecord<String, String> rec) {
            long second = System.currentTimeMillis() / 1000;
            st.rawDeliveries.increment();

            Instant occurredAt = parseOccurredAt(rec.value());
            String eventId = parseEventId(rec.value());

            if (cfg.processDelayMs() > 0) {
                LoadRunner.sleep(cfg.processDelayMs());
            }

            // Business-идемпотентность (этап 6): eventId «помним».
            // Повторная доставка того же eventId -> шлюз может быть вызван,
            // но второго BUSINESS-ЭФФЕКТА не будет.
            boolean firstTime = st.seenEventIds.add(eventId);
            for (int attempt = 0; attempt < MAX_ATTEMPTS; attempt++) {
                try {
                    gateway.call(); // rate limit -> breaker -> шлюз
                    if (firstTime) {
                        st.uniqueEffects.increment();
                    }
                    long e2eMs = occurredAt == null ? -1
                            : Duration.between(occurredAt, Instant.now()).toMillis();
                    if (e2eMs >= 0) {
                        st.e2eLatenciesMs.add(e2eMs);
                    }
                    st.perSecond.computeIfAbsent(second, k -> new LongAdder()).increment();
                    metrics.recordThroughputTick();
                    return;
                } catch (TransientException e) {
                    // и сбой шлюза, и CircuitBreakerOpenException (fail fast)
                    if (attempt < MAX_ATTEMPTS - 1) {
                        st.retries.increment();
                        LoadRunner.sleep(RETRY_BACKOFF_MS[attempt]);
                    } else {
                        st.dlt.increment();
                        log.warn("[{}] {} record {} -> DLT (retries exhausted: {})",
                                cfg.name(), memberId, rec.key(), e.getMessage());
                    }
                }
            }
        }

        private Instant parseOccurredAt(String value) {
            try {
                JsonNode n = json.readTree(value);
                String s = n.path("occurredAt").asText(null);
                return s == null ? null : Instant.parse(s);
            } catch (Exception e) {
                return null;
            }
        }

        private String parseEventId(String value) {
            try {
                return json.readTree(value).path("eventId").asText("unknown");
            } catch (Exception e) {
                return "unknown";
            }
        }
    }

    // ============================ lag sampler ============================

    /**
     * Периодически меряем lag: endOffset - committedOffset по партициям
     * группы (та же формула, что и в сервисах: ConsumerMetrics.setLag).
     * {@code peakLag} — «насколько consumer не успевал», {@code endLag} —
     * «догнал ли он в конце».
     */
    private Thread startLagSampler(LoadScenarioConfig cfg, SharedState st,
                                   AtomicBoolean done, ConsumerMetrics metrics) {
        Thread t = new Thread(() -> {
            Properties props = new Properties();
            props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, cfg.bootstrap());
            try (Admin admin = Admin.create(props)) {
                while (!done.get()) {
                    try {
                        Map<TopicPartition, OffsetAndMetadata> committed =
                                admin.listConsumerGroupOffsets(cfg.group())
                                        .partitionsToOffsetAndMetadata().get(2, TimeUnit.SECONDS);
                        Map<TopicPartition, OffsetSpec> specs = new HashMap<>();
                        for (TopicPartitionInfo info : admin.describeTopics(List.of(cfg.topic()))
                                .all().get(2, TimeUnit.SECONDS)
                                .get(cfg.topic()).partitions()) {
                            specs.put(new TopicPartition(cfg.topic(), info.partition()),
                                    OffsetSpec.latest());
                        }
                        Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> ends =
                                admin.listOffsets(specs).all().get(2, TimeUnit.SECONDS);
                        long total = 0;
                        for (Map.Entry<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> e
                                : ends.entrySet()) {
                            TopicPartition tp = e.getKey();
                            long end = e.getValue().offset();
                            OffsetAndMetadata c = committed.get(tp);
                            // без коммита — lag ещё не определён
                            // (consumer только присоединяется к группе)
                            if (c == null) {
                                continue;
                            }
                            long lag = Math.max(0, end - c.offset());
                            total += lag;
                            metrics.setLag(cfg.topic(), tp.partition(), lag);
                        }
                        st.endLag.set(total);
                        st.peakLag.accumulateAndGet(total, Math::max);
                    } catch (Exception e) {
                        // transient (например, группа ещё не зарегистрирована)
                    }
                    sleep(cfg.lagSampleMs());
                }
            } catch (Exception e) {
                log.warn("[{}] lag sampler stopped: {}", cfg.name(), e.toString());
            }
        }, "lag-sampler");
        t.setDaemon(true);
        t.start();
        return t;
    }

    // ============================ outcome ============================

    private LoadScenarioOutcome buildOutcome(LoadScenarioConfig cfg, SharedState st,
                                             GatewaySimulator gateway,
                                             ConsumerMetrics metrics, long durationMs) {
        long produced = cfg.total();
        long raw = st.rawDeliveries.sum();
        long unique = st.uniqueEffects.sum();
        long dlt = st.dlt.sum();
        long lost = Math.max(0, produced - unique - dlt);

        long throughputPeak = 0;
        long throughputSum = 0;
        for (LongAdder v : st.perSecond.values()) {
            throughputPeak = Math.max(throughputPeak, v.sum());
            throughputSum += v.sum();
        }
        double seconds = Math.max(1, durationMs / 1000.0);
        double avg = throughputSum / seconds;

        List<Long> e2e = new ArrayList<>(st.e2eLatenciesMs);
        e2e.sort(Long::compareTo);

        Map<String, Long> perMember = new HashMap<>();
        st.perMember.forEach((k, v) -> perMember.put(k, v.sum()));

        return new LoadScenarioOutcome(
                cfg.name(), produced, raw, unique, raw - unique, dlt, lost,
                st.peakLag.get(), st.endLag.get(),
                durationMs, throughputPeak, avg,
                e2e.size(), percentile(e2e, 0.50), percentile(e2e, 0.95),
                percentile(e2e, 0.99),
                Map.copyOf(perMember),
                gateway.calls(), gateway.failures(), gateway.breakerRejected(),
                gateway.maxBreakerState(), gateway.acquireWaitMs(),
                metrics);
    }

    private static long percentile(List<Long> sorted, double q) {
        if (sorted.isEmpty()) {
            return -1;
        }
        int idx = (int) Math.max(0, Math.min(sorted.size() - 1,
                Math.ceil(q * sorted.size()) - 1));
        return sorted.get(idx);
    }

    static void sleep(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /** Счётчики сценария (thread-safe: несколько consumer-потоков). */
    static final class SharedState {
        final LongAdder rawDeliveries = new LongAdder();
        final LongAdder uniqueEffects = new LongAdder();
        final LongAdder dlt = new LongAdder();
        final LongAdder retries = new LongAdder();
        final Set<String> seenEventIds = ConcurrentHashMap.newKeySet();
        final Map<String, LongAdder> perMember = new ConcurrentHashMap<>();
        final List<Long> e2eLatenciesMs = Collections.synchronizedList(new ArrayList<>());
        final Map<Long, LongAdder> perSecond = new ConcurrentHashMap<>();
        final AtomicLong peakLag = new AtomicLong(0);
        final AtomicLong endLag = new AtomicLong(0);
    }
}
