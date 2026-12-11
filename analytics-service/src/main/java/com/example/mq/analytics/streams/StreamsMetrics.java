package com.example.mq.analytics.streams;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StoreQueryParameters;
import org.apache.kafka.streams.state.KeyValueIterator;
import org.apache.kafka.streams.state.QueryableStoreTypes;
import org.apache.kafka.streams.state.ReadOnlyKeyValueStore;
import org.apache.kafka.streams.state.ReadOnlyWindowStore;
import org.apache.kafka.streams.kstream.Windowed;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Метрики Kafka Streams (этап 16): Micrometer gauges + снимок для REST.
 *
 * <p>Что меряется и как:
 * <ul>
 *   <li><b>input rate / output rate</b> — собственные счётчики в topology
 *       (peek на источниках и на to-узах), rate по 60-сек окну;</li>
 *   <li><b>late</b> — события, ушедшие в late-топик (не попали в агрегаты);</li>
 *   <li><b>e2e latency</b> — от occurredAt события до момента обработки
 *       (среднее за 60 с);</li>
 *   <li><b>state store size</b> — approximateNumEntries по queryable stores
 *       (количество записей в RocksDB);</li>
 *   <li><b>commit interval</b> — интервал между «коммитами с изменениями»:
 *       меряется по offset'ам changelog-топиков (см. ниже), а не по
 *       встроенным метрикам (их в этой версии API мало).</li>
 * </ul>
 *
 * <p><b>Commit interval через changelog</b> — учебная хитрость, которая
 * показывает механику: каждый коммит состояния пишёт изменившиеся записи в
 * changelog-топики {@code <store>-changelog}. Сэмплер раз в секунду смотрит
 * суммарные latest offsets трёх changelog-топиков; рост = «был коммит с
 * изменениями»; разница во времени между такими ростами = commit interval.
 * (В steady state без новых данных коммиты с изменениями не случаются —
 * это корректно: состояние не менялось.)
 */
@Component
public class StreamsMetrics {

    private static final Logger log = LoggerFactory.getLogger(StreamsMetrics.class);

    private static final List<String> KV_STORES = List.of(
            AnalyticsTopics.STORE_ORDERS_WATERMARK,
            AnalyticsTopics.STORE_PAYMENTS_WATERMARK,
            AnalyticsTopics.STORE_PRODUCT_ORDER_COUNTS,
            AnalyticsTopics.STORE_ORDER_STATUS_COUNTS,
            AnalyticsTopics.STORE_PRODUCT_PAID_COUNT,
            AnalyticsTopics.STORE_PRODUCT_PAID_TOTAL,
            AnalyticsTopics.STORE_PAID_TOTAL,
            AnalyticsTopics.STORE_PRODUCT_STATS,
            AnalyticsTopics.STORE_PRODUCT_STATS_FINAL);

    // Stores, чьи changelog-топики метрика считает (KIP-217: <appId>-<store>-changelog)
    private static final List<String> CHANGELOG_STORES = List.of(
            AnalyticsTopics.STORE_ORDERS_WATERMARK,
            AnalyticsTopics.STORE_PRODUCT_ORDER_COUNTS,
            AnalyticsTopics.STORE_PAID_TOTAL);

    private final MeterRegistry registry;
    private final StreamsMetricsState state;

    private volatile StreamsManager manager;
    private volatile ScheduledExecutorService sampler;

    private final AtomicLong commitsWithChanges = new AtomicLong();
    private final AtomicLong lastCommitAtMs = new AtomicLong();
    private final AtomicLong lastCommitIntervalMs = new AtomicLong();
    private final ConcurrentHashMap<String, Integer> changelogPartitions = new ConcurrentHashMap<>();
    private final Object changelogLock = new Object();
    private long lastChangelogTotal = -1;

    public StreamsMetrics(MeterRegistry registry, StreamsMetricsState state) {
        this.registry = registry;
        this.state = state;
    }

    /** Вызывается StreamsManager перед стартом сэмплера (разбивает цикл). */
    public void bind(StreamsManager manager) {
        this.manager = manager;
    }

    public void start() {
        registerGauges();
        sampler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "analytics-commit-sampler");
            t.setDaemon(true);
            return t;
        });
        sampler.scheduleAtFixedRate(this::sampleChangelog, 500, 1000, TimeUnit.MILLISECONDS);
    }

    public void stop() {
        ScheduledExecutorService s = sampler;
        if (s != null) {
            s.shutdownNow();
            sampler = null;
        }
    }

    private void registerGauges() {
        Gauge.builder("mq.streams.input.records", state, StreamsMetricsState::inputTotal)
                .description("Всего входящих событий (orders + payments)")
                .register(registry);
        Gauge.builder("mq.streams.input.rate", state, StreamsMetricsState::inputRatePerSec)
                .description("Входящие события, rec/s (60s окно)")
                .register(registry);
        Gauge.builder("mq.streams.output.records", state, StreamsMetricsState::outputTotal)
                .description("Всего исходящих записей статистики")
                .register(registry);
        Gauge.builder("mq.streams.output.rate", state, StreamsMetricsState::outputRatePerSec)
                .description("Исходящие записи статистики, rec/s (60s окно)")
                .register(registry);
        Gauge.builder("mq.streams.late.records", state, StreamsMetricsState::lateTotal)
                .description("События, ушедшие в late-топик (не попали в агрегаты)")
                .register(registry);
        Gauge.builder("mq.streams.e2e.latency.avg.ms", state, StreamsMetricsState::e2eLatencyAvgMs)
                .description("Средний e2e latency: occurredAt -> обработка (60s окно), мс")
                .register(registry);
        Gauge.builder("mq.streams.commits.total", this, m -> commitsWithChanges.get())
                .description("Коммиты состояния с изменениями (рост changelog-топиков)")
                .register(registry);
        Gauge.builder("mq.streams.commit.interval.ms", this, m -> lastCommitIntervalMs.get())
                .description("Интервал между коммитами с изменениями, мс")
                .register(registry);
        Gauge.builder("mq.streams.state.entries", this, m -> stateEntriesTotal())
                .description("Всего записей во всех state store (RocksDB)")
                .register(registry);
    }

    // ==================== state store size ====================

    public long stateEntriesTotal() {
        return storeSizes().values().stream().mapToLong(Long::longValue).sum();
    }

    /** Записей в каждом state store (queryable stores; неготовые — 0/нет). */
    public Map<String, Long> storeSizes() {
        Map<String, Long> sizes = new TreeMap<>();
        KafkaStreams s = currentStreams();
        if (s == null) {
            return sizes;
        }
        for (String storeName : KV_STORES) {
            try {
                ReadOnlyKeyValueStore<Object, Object> store = s.store(
                        StoreQueryParameters.fromNameAndType(storeName, QueryableStoreTypes.keyValueStore()));
                sizes.put(storeName, store.approximateNumEntries());
            } catch (Exception e) {
                // store не готов (задача ещё не поднялась) — пропускаем
            }
        }
        try {
            ReadOnlyWindowStore<Object, Object> windowStore = s.store(
                    StoreQueryParameters.fromNameAndType(
                            AnalyticsTopics.STORE_ORDER_WINDOWS, QueryableStoreTypes.windowStore()));
            long n = 0;
            try (KeyValueIterator<Windowed<Object>, Object> it = windowStore.all()) {
                while (it.hasNext()) {
                    it.next();
                    n++;
                }
            }
            sizes.put(AnalyticsTopics.STORE_ORDER_WINDOWS, n);
        } catch (Exception ignore) {
            // window store не готов
        }
        return sizes;
    }

    // ==================== commit interval (по changelog) ====================

    private void sampleChangelog() {
        try {
            StreamsManager mgr = manager;
            Admin admin = mgr == null ? null : mgr.admin();
            if (admin == null || currentStreams() == null) {
                return;
            }
            long total = 0;
            boolean any = false;
            String appId = mgr.applicationId();
            for (String store : CHANGELOG_STORES) {
                Long offset = latestOffset(admin, AnalyticsTopics.changelogTopic(appId, store));
                if (offset != null) {
                    total += offset;
                    any = true;
                }
            }
            if (!any) {
                return;
            }
            synchronized (changelogLock) {
                if (lastChangelogTotal < 0) {
                    lastChangelogTotal = total;
                    return;
                }
                if (total > lastChangelogTotal) {
                    long now = System.currentTimeMillis();
                    long last = lastCommitAtMs.get();
                    if (last > 0) {
                        lastCommitIntervalMs.set(now - last);
                    }
                    lastCommitAtMs.set(now);
                    commitsWithChanges.incrementAndGet();
                    lastChangelogTotal = total;
                }
            }
        } catch (Exception e) {
            log.debug("commit sampler: {}", e.getMessage());
        }
    }

    private Long latestOffset(Admin admin, String topic) {
        try {
            Integer cached = changelogPartitions.get(topic);
            int partitions = (cached != null && cached > 0) ? cached : describePartitions(admin, topic);
            if (partitions <= 0) {
                return null; // changelog ещё не создан
            }
            changelogPartitions.put(topic, partitions);
            Map<TopicPartition, OffsetSpec> specs = new HashMap<>();
            for (int i = 0; i < partitions; i++) {
                specs.put(new TopicPartition(topic, i), OffsetSpec.latest());
            }
            Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> offsets =
                    admin.listOffsets(specs).all().get(5, TimeUnit.SECONDS);
            long sum = 0;
            for (ListOffsetsResult.ListOffsetsResultInfo info : offsets.values()) {
                sum += info.offset();
            }
            return sum;
        } catch (Exception e) {
            return null;
        }
    }

    private int describePartitions(Admin admin, String topic) {
        try {
            TopicDescription desc =
                    admin.describeTopics(Set.of(topic)).allTopicNames().get(5, TimeUnit.SECONDS).get(topic);
            if (desc == null) {
                return -1;
            }
            return desc.partitions().stream().mapToInt(TopicPartitionInfo::partition).sum();
        } catch (Exception e) {
            return -1; // топик ещё не существует
        }
    }

    // ==================== snapshot ====================

    /** Снимок для /internal/analytics/metrics. */
    public Map<String, Object> snapshot() {
        Map<String, Object> m = new LinkedHashMap<>(state.snapshot());
        m.put("commitsWithChanges", commitsWithChanges.get());
        m.put("lastCommitIntervalMs", lastCommitIntervalMs.get());
        m.put("stateEntriesTotal", stateEntriesTotal());
        m.put("stateEntries", storeSizes());
        StreamsManager mgr = manager;
        m.put("streamsState", mgr == null ? "STOPPED" : mgr.state());
        return m;
    }

    private KafkaStreams currentStreams() {
        StreamsManager mgr = manager;
        return mgr == null ? null : mgr.streams();
    }
}
