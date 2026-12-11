package com.example.mq.analytics.streams;

import com.example.mq.analytics.AnalyticsProperties;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StoreQueryParameters;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.state.KeyValueIterator;
import org.apache.kafka.streams.state.QueryableStoreTypes;
import org.apache.kafka.streams.state.ReadOnlyKeyValueStore;
import org.apache.kafka.streams.KeyValue;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

/**
 * Жизненный цикл Kafka Streams (этап 16): старт/стоп с контекстом Spring,
 * создание топиков, REPLAY (offsets -> earliest + очистка stateDir + рестарт)
 * и снимок состояния (queryable stores) для REST API.
 *
 * <p>Replay без «смаза» статистики:
 * <ol>
 *   <li>останавливаем Streams (коммит текущих offsets);</li>
 *   <li>offsets consumer-группы на входе переводим на earliest;</li>
 *   <li>вычищаем stateDir (локальные RocksDB-хранилища);</li>
 *   <li>стартуем заново: агрегаты (count/sum) пересчитываются с нуля —
 *       результат тот же, что при инкрементальной обработке.</li>
 * </ol>
 * (Альтернативный сценарий — «recovery» — НЕ вычищает offsets: состояние
 * восстанавливается из changelog-топиков, см. тест
 * stateStoreRecoveryAfterRestart.)
 */
@Component
public class StreamsManager implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(StreamsManager.class);

    private final AnalyticsProperties props;
    private final AnalyticsTopology topologyFactory;
    private final StreamsMetricsState metricsState;
    private final StreamsMetrics streamsMetrics;
    private final com.fasterxml.jackson.databind.ObjectMapper json;

    private volatile KafkaStreams streams;
    private volatile Admin admin;
    private volatile boolean running;

    public StreamsManager(AnalyticsProperties props, AnalyticsTopology topologyFactory,
                          StreamsMetricsState metricsState, StreamsMetrics streamsMetrics,
                          com.fasterxml.jackson.databind.ObjectMapper json) {
        this.props = props;
        this.topologyFactory = topologyFactory;
        this.metricsState = metricsState;
        this.streamsMetrics = streamsMetrics;
        this.json = json;
    }

    @Override
    public void start() {
        admin = Admin.create(Map.of(
                AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, props.bootstrapServers()));
        ensureTopics();
        Topology topology = topologyFactory.build(props, metricsState);
        KafkaStreams s = createStreams(topology);
        s.start();
        streams = s;
        running = true;
        streamsMetrics.bind(this);
        streamsMetrics.start();
        log.info("Kafka Streams запущен: application.id={}, stateDir={}, guarantee={}",
                props.applicationId(), props.stateDir(), props.processingGuarantee());
        log.info("Topology: {}", topology.describe());
    }

    @Override
    public void stop() {
        running = false;
        streamsMetrics.stop();
        if (streams != null) {
            try {
                streams.close(Duration.ofSeconds(30));
            } catch (Exception e) {
                log.warn("Ошибка при остановке Streams: {}", e.getMessage());
            }
            streams = null;
        }
        if (admin != null) {
            try {
                admin.close();
            } catch (Exception ignore) {
                // уже закрыт
            }
            admin = null;
        }
        log.info("Kafka Streams остановлен");
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    private KafkaStreams createStreams(Topology topology) {
        Properties p = new Properties();
        p.put(StreamsConfig.APPLICATION_ID_CONFIG, props.applicationId());
        p.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, props.bootstrapServers());
        p.put(StreamsConfig.STATE_DIR_CONFIG, props.stateDir());
        p.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, String.valueOf(props.commitIntervalMs()));
        p.put(StreamsConfig.NUM_STREAM_THREADS_CONFIG, String.valueOf(props.streamThreads()));
        p.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, props.processingGuarantee());
        p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        p.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, stringSerdeClassName());
        p.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, stringSerdeClassName());
        return new KafkaStreams(topology, p);
    }

    /**
     * В этой версии клиента класса StringSerde нет — String-серде живёт
     * внутри Serdes (Serdes$StringSerde).
     */
    private static String stringSerdeClassName() {
        return Serdes.String().serializer().getClass().getName();
    }

    /** Выходные и входные топики создаём сами (идемпотентно). */
    private void ensureTopics() {
        Admin a = admin();
        Set<String> topics = Set.of(
                props.inputOrdersTopic(),
                props.inputPaymentsTopic(),
                props.outputTopic(AnalyticsTopics.PRODUCT_STATS),
                props.outputTopic(AnalyticsTopics.STATUS_COUNTS),
                props.outputTopic(AnalyticsTopics.PAID_TOTAL),
                props.outputTopic(AnalyticsTopics.ORDER_WINDOWS),
                props.outputTopic(AnalyticsTopics.LATE));
        Set<String> existing;
        try {
            existing = a.listTopics().names().get(10, TimeUnit.SECONDS);
        } catch (Exception e) {
            throw new IllegalStateException("cannot list topics: " + e.getMessage(), e);
        }
        for (String t : topics) {
            if (existing.contains(t)) {
                continue;
            }
            try {
                a.createTopics(List.of(new NewTopic(t, 3, (short) 1))).all()
                        .get(10, TimeUnit.SECONDS);
                log.info("Топик создан: {}", t);
            } catch (Exception e) {
                // TopicExistsException и т.п. — не фатально (топик уже существует)
                log.debug("Не создал топик {} (уже есть?): {}", t, e.getMessage());
            }
        }
    }

    // ==================== REPLAY ====================

    /**
     * Повторная обработка с самого начала: offsets входов -> earliest,
     * stateDir вычищен, Streams перезапущен. Агрегаты пересчитываются с нуля
     * и дают тот же результат (count/sum). ВАЖНО: outgoing-топики получат
     * повторные записи статистики — downstream должен быть идемпотентен
     * (ключ + момент времени записи), см. README «Этап 16», раздел replay.
     */
    public void replay() {
        log.info("Replay: остановка Streams...");
        if (streams != null) {
            try {
                streams.close(Duration.ofSeconds(30));
            } catch (Exception e) {
                log.warn("Ошибка при остановке Streams (replay): {}", e.getMessage());
            }
            streams = null;
        }

        Admin a = admin();
        Map<TopicPartition, OffsetSpec> specs = earliestSpecs(
                props.inputOrdersTopic(), props.inputPaymentsTopic());
        if (!specs.isEmpty()) {
            try {
                // В этой версии клиента нет updateOffsets(OffsetSpec) —
                // берём earliest-смещения явно и фиксируем их через KIP-106.
                Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> offsets =
                        a.listOffsets(specs).all().get(10, TimeUnit.SECONDS);
                Map<TopicPartition, OffsetAndMetadata> toSet = new LinkedHashMap<>();
                offsets.forEach((tp, info) -> toSet.put(tp, new OffsetAndMetadata(info.offset())));
                a.alterConsumerGroupOffsets(props.applicationId(), toSet)
                        .all().get(10, TimeUnit.SECONDS);
                log.info("Replay: offsets группы {} сброшены на earliest ({} партиций)",
                        props.applicationId(), toSet.size());
            } catch (Exception e) {
                throw new IllegalStateException("cannot reset offsets for replay: " + e.getMessage(), e);
            }
        }

        wipeStateDir();

        KafkaStreams s = createStreams(topologyFactory.build(props, metricsState));
        s.start();
        streams = s;
        log.info("Replay: Streams перезапущен — пересчитывает статистику с нуля");
    }

    private Map<TopicPartition, OffsetSpec> earliestSpecs(String... topics) {
        Map<TopicPartition, OffsetSpec> specs = new LinkedHashMap<>();
        Admin a = admin();
        for (String t : topics) {
            try {
                var futures = a.describeTopics(Set.of(t)).allTopicNames();
                var desc = futures.get(10, TimeUnit.SECONDS).get(t);
                if (desc == null) {
                    continue;
                }
                for (var partition : desc.partitions()) {
                    specs.put(new TopicPartition(t, partition.partition()), OffsetSpec.earliest());
                }
            } catch (Exception e) {
                log.warn("Replay: не удалось прочитать метадатики топика {}: {}", t, e.getMessage());
            }
        }
        return specs;
    }

    private void wipeStateDir() {
        Path dir = Path.of(props.stateDir());
        if (!Files.exists(dir)) {
            return;
        }
        try (Stream<Path> walk = Files.walk(dir)) {
            walk.sorted(Comparator.reverseOrder())
                    .forEach(p -> {
                        try {
                            Files.delete(p);
                        } catch (Exception ignore) {
                            // файл мог исчезнуть/быть занят — state всё равно будет
                            // восстановлен из changelog/пересчёта
                        }
                    });
            log.info("Replay: stateDir {} вычищен", dir.toAbsolutePath());
        } catch (Exception e) {
            log.warn("Replay: stateDir не удалось вычистить полностью: {}", e.getMessage());
        }
    }

    // ==================== доступ к Streams / состоянию ====================

    public KafkaStreams streams() {
        return streams;
    }

    /** application.id (нужен для имён changelog-топиков, KIP-217). */
    public String applicationId() {
        return props.applicationId();
    }

    public Admin admin() {
        return admin;
    }

    /** Состояние приложения Streams (RUNNING/REBALANCING/...). */
    public String state() {
        KafkaStreams s = streams;
        return s == null ? "STOPPED" : s.state().name();
    }

    /**
     * Снимок состояния для /internal/analytics/stats: содержимое ключевых
     * stores (queryable stores) + размеры всех stores. Если задачи ещё не
     * поднялись — stores «не готовы» и отдаём пустое с пометкой.
     */
    public Map<String, Object> stateSnapshot() {
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("state", state());
        KafkaStreams s = streams;
        if (s == null) {
            result.put("stores", Map.of());
            return result;
        }
        Map<String, Object> stores = new LinkedHashMap<>();
        try {
            stores.put(AnalyticsTopics.STORE_PRODUCT_STATS_FINAL,
                    kvAll(s, AnalyticsTopics.STORE_PRODUCT_STATS_FINAL,
                            JsonSerde.of(ProductStats.class, json).deserializer()));
            stores.put(AnalyticsTopics.STORE_PRODUCT_ORDER_COUNTS,
                    kvAll(s, AnalyticsTopics.STORE_PRODUCT_ORDER_COUNTS,
                            Serdes.Long().deserializer()));
            stores.put(AnalyticsTopics.STORE_ORDER_STATUS_COUNTS,
                    kvAll(s, AnalyticsTopics.STORE_ORDER_STATUS_COUNTS,
                            Serdes.Long().deserializer()));
            stores.put(AnalyticsTopics.STORE_PAID_TOTAL,
                    kvAll(s, AnalyticsTopics.STORE_PAID_TOTAL,
                            JsonSerde.of(java.math.BigDecimal.class, json).deserializer()));
        } catch (Exception e) {
            stores.put("note", "stores ещё не готовы (задачи поднимаются/восстанавливаются)");
        }
        stores.put("sizes", streamsMetrics.storeSizes());
        result.put("stores", stores);
        return result;
    }

    /**
     * Всё содержимое queryable store. В этой версии API queryable stores
     * возвращают сырые байты (серде не подключается) — декодируем сами.
     */
    private Map<String, Object> kvAll(KafkaStreams s, String storeName,
                                      org.apache.kafka.common.serialization.Deserializer<?> valueDecoder) {
        ReadOnlyKeyValueStore<Object, Object> store = s.store(
                StoreQueryParameters.fromNameAndType(storeName, QueryableStoreTypes.keyValueStore()));
        Map<String, Object> out = new TreeMap<>();
        try (KeyValueIterator<Object, Object> it = store.all()) {
            while (it.hasNext()) {
                KeyValue<Object, Object> kv = it.next();
                String key = kv.key instanceof byte[] kb
                        ? new String(kb, java.nio.charset.StandardCharsets.UTF_8)
                        : String.valueOf(kv.key);
                Object value = kv.value instanceof byte[] vb
                        ? valueDecoder.deserialize(storeName, vb)
                        : kv.value;
                out.put(key, value);
            }
        }
        return out;
    }
}
