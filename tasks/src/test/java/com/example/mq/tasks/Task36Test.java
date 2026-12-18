package com.example.mq.tasks;

import com.example.mq.analytics.AnalyticsProperties;
import com.example.mq.analytics.streams.AnalyticsTopics;
import com.example.mq.analytics.streams.AnalyticsTopology;
import com.example.mq.analytics.streams.StreamsManager;
import com.example.mq.analytics.streams.StreamsMetrics;
import com.example.mq.analytics.streams.StreamsMetricsState;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.junit.jupiter.api.condition.EnabledIf;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Задача 36: Kafka Streams — stateful-агрегаты + replay
 * (docs/learning-map.md, P11).
 *
 * <p>Сквозной сценарий (тесты ПО ПОРЯДКУ, общее состояние; без
 * Spring — компоненты собраны вручную, как в эталонном IT):
 * <ol>
 *   <li><b>statefulAggregation</b>: заказы/платежи -> counts/sums в
 *       state store (RocksDB, keyBy productId) и outgoing-топики:
 *       product.stats p1={2,1,100.50}, p2={2,1,250.00},
 *       paid.total TOTAL=350.50, status.counts CREATED=4/PAID=1/
 *       CONFIRMED=1; queryable store совпадает с топиками;
 *       changelog-топики созданы (KIP-217);</li>
 *   <li><b>replayRecomputesSameStats</b>: offsets -> earliest +
 *       вычистить stateDir + рестарт: агрегаты пересчитаны с нуля и
 *       дают ТОТ ЖЕ результат (без «смаза»);</li>
 *   <li><b>stateRecoveryFromChangelog</b>: stateDir вычищен, consumer
 *       group + changelog НЕ тронуты: store восстановлен из
 *       changelog-топиков, обработка продолжается.</li>
 * </ol>
 *
 * <p>Эталон: git show reference/v1.0:analytics-service/src/test/java/com/example/mq/analytics/AnalyticsIntegrationTest.java
 */
@Disabled("Задача 36 Kafka Streams (agg + replay): включите после выполнения (снять @Disabled — см. docs/learning-prompts.md)")
@Tag("task36")
@Testcontainers
@EnabledIf("com.example.mq.tasks.test.DockerCondition#isDockerAvailable")
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class Task36Test {

    private static final Logger log = LoggerFactory.getLogger(Task36Test.class);

    @Container
    static KafkaContainer kafka = new KafkaContainer("apache/kafka:3.7.0");

    static AnalyticsProperties props;
    static ObjectMapper json;
    static StreamsMetricsState state;
    static StreamsMetrics metrics;
    static StreamsManager manager;
    static KafkaProducer<String, String> producer;
    static Path stateDir;

    /** Базовое «время события»: минута, сдвинутая на час назад (окна предсказуемы). */
    static long t0 = alignMinute(Instant.now().minusSeconds(3600).toEpochMilli());

    @BeforeAll
    static void setup() throws Exception {
        json = new ObjectMapper();
        stateDir = Files.createTempDirectory("task36-state");

        props = new AnalyticsProperties();
        props.setApplicationId("task36-" + System.nanoTime());
        props.setBootstrapServers(kafka.getBootstrapServers());
        props.setStateDir(stateDir.toString());
        props.setCommitIntervalMs(500);
        props.setStreamThreads(1);
        props.setProcessingGuarantee("exactly_once_v2");
        props.setLateGraceMs(5_000);
        props.setWindowSizeMs(60_000);
        props.setWindowGraceMs(5_000);

        state = new StreamsMetricsState();
        metrics = new StreamsMetrics(new SimpleMeterRegistry(), state);
        manager = new StreamsManager(props, new AnalyticsTopology(json), state, metrics, json);
        manager.start();

        Properties pp = new Properties();
        pp.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        pp.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        pp.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        producer = new KafkaProducer<>(pp);
    }

    @AfterAll
    static void teardown() {
        if (producer != null) {
            producer.close();
        }
        if (manager != null) {
            manager.stop();
        }
        deleteRecursively(stateDir);
    }

    // ==================== 1. stateful-агрегаты ====================

    @Test
    @Order(1)
    void statefulAggregation_countsSumsInStoreAndTopics() throws Exception {
        long t = t0;
        // Заказы: p1 — 2 created + paid + confirmed, p2 — 2 created
        produceOrder(props.inputOrdersTopic(), "O1", "p1", "OrderCreated", t, null);
        produceOrder(props.inputOrdersTopic(), "O2", "p1", "OrderCreated", t + 1_000, null);
        produceOrder(props.inputOrdersTopic(), "O3", "p2", "OrderCreated", t + 2_000, null);
        produceOrder(props.inputOrdersTopic(), "O4", "p1", "OrderPaid", t + 3_000, null);
        // «будущие» события закрывают окно [t0, t0+60s) для оконных агрегатов
        produceOrder(props.inputOrdersTopic(), "O5", "p1", "OrderConfirmed", t + 70_000, null);
        produceOrder(props.inputOrdersTopic(), "O6", "p2", "OrderCreated", t + 71_000, null);
        // Платежи
        producePayment(props.inputPaymentsTopic(), "P1", "p1", t + 4_000, "100.50");
        producePayment(props.inputPaymentsTopic(), "P2", "p2", t + 5_000, "250.00");

        // --- product.stats: p1 {orders=2, paid=1, paidTotal=100.50}, p2 {2, 1, 250.00} ---
        JsonNode p1 = waitProductStats("p1", 2, 1, new BigDecimal("100.50"), 0L);
        JsonNode p2 = waitProductStats("p2", 2, 1, new BigDecimal("250.00"), 0L);
        assertThat(p1).as("p1 статистика посчитана").isNotNull();
        assertThat(p2).as("p2 статистика посчитана").isNotNull();

        // --- paid.total: TOTAL = 350.50 ---
        waitTopicRecord(props.outputTopic(AnalyticsTopics.PAID_TOTAL),
                r -> AnalyticsTopics.TOTAL_KEY.equals(r.key())
                        && new BigDecimal(r.value()).compareTo(new BigDecimal("350.50")) == 0,
                "paid.total TOTAL=350.50");

        // --- status.counts: CREATED=4, PAID=1, CONFIRMED=1 ---
        waitTopicRecord(props.outputTopic(AnalyticsTopics.STATUS_COUNTS),
                r -> "CREATED".equals(r.key()) && "4".equals(r.value()), "status CREATED=4");
        waitTopicRecord(props.outputTopic(AnalyticsTopics.STATUS_COUNTS),
                r -> "PAID".equals(r.key()) && "1".equals(r.value()), "status PAID=1");
        waitTopicRecord(props.outputTopic(AnalyticsTopics.STATUS_COUNTS),
                r -> "CONFIRMED".equals(r.key()) && "1".equals(r.value()), "status CONFIRMED=1");

        // --- state store (RocksDB) через queryable store ---
        waitForStoreCondition(
                snapshot -> asLong(storeValue(snapshot, AnalyticsTopics.STORE_PRODUCT_ORDER_COUNTS, "p1")) == 2
                        && asLong(storeValue(snapshot, AnalyticsTopics.STORE_PRODUCT_ORDER_COUNTS, "p2")) == 2,
                "product-order-counts p1=2, p2=2 в state store");

        // --- метрики + changelog (KIP-217) ---
        assertThat(state.inputTotal()).as("входящих событий: 8").isEqualTo(8);
        assertThat(state.outputTotal()).as("исходящие записи статистики были").isGreaterThan(0);
        assertThat(metrics.stateEntriesTotal()).as("записи в state store есть").isGreaterThan(0);
        assertThat(changelogTopics()).as("changelog-топики stores созданы (KIP-217)").isNotEmpty();
        log.info("Task36 aggregation OK: p1={}, p2={}", p1, p2);
    }

    // ==================== 2. replay ====================

    @Test
    @Order(2)
    void replayRecomputesSameStats_noSmearing() throws Exception {
        String statsTopic = props.outputTopic(AnalyticsTopics.PRODUCT_STATS);
        long minNewOffset = endOffsets(statsTopic).values().stream()
                .mapToLong(Long::longValue).max().orElse(0L);
        long inputBefore = state.inputTotal();

        manager.replay();

        // В НОВЫХ записях (offset >= minNewOffset) p1/p2 те же значения — НЕ удвоенные
        waitProductStats("p1", 2, 1, new BigDecimal("100.50"), minNewOffset);
        waitProductStats("p2", 2, 1, new BigDecimal("250.00"), minNewOffset);
        waitForStoreCondition(
                snapshot -> asLong(storeValue(snapshot, AnalyticsTopics.STORE_PRODUCT_ORDER_COUNTS, "p1")) == 2
                        && asLong(storeValue(snapshot, AnalyticsTopics.STORE_PRODUCT_ORDER_COUNTS, "p2")) == 2
                        && asLong(storeValue(snapshot, AnalyticsTopics.STORE_ORDER_STATUS_COUNTS, "CREATED")) == 4,
                "store после replay: p1=2, p2=2, CREATED=4 (не 4/4/8)");
        assertThat(state.inputTotal())
                .as("после replay обработаны все события ещё раз (мин. +8)")
                .isGreaterThanOrEqualTo(inputBefore + 8);
        log.info("Task36 replay OK: offsets->earliest + чистый stateDir -> статистика прежняя");
    }

    // ==================== 3. recovery из changelog ====================

    @Test
    @Order(3)
    void stateRecoveryFromChangelog_storeRestored() throws Exception {
        // Останавливаем (offsets закоммичены), вычищаем stateDir
        manager.stop();
        deleteRecursively(stateDir);
        manager.start();

        // Store восстановлен из changelog-топиков:
        waitForStoreCondition(
                snapshot -> asLong(storeValue(snapshot, AnalyticsTopics.STORE_PRODUCT_ORDER_COUNTS, "p1")) == 2
                        && asLong(storeValue(snapshot, AnalyticsTopics.STORE_PRODUCT_ORDER_COUNTS, "p2")) == 2
                        && asLong(storeValue(snapshot, AnalyticsTopics.STORE_ORDER_STATUS_COUNTS, "CREATED")) == 4,
                "store восстановлен из changelog: p1=2, p2=2, CREATED=4");
        waitForStoreCondition(
                snapshot -> {
                    Object paid = storeValue(snapshot, AnalyticsTopics.STORE_PAID_TOTAL,
                            AnalyticsTopics.TOTAL_KEY);
                    return paid instanceof BigDecimal b
                            && b.compareTo(new BigDecimal("350.50")) == 0;
                },
                "paid-total восстановлен: TOTAL=350.50");
        // И поток жив: новое событие продолжает учитываться (PAID -> 2)
        produceOrder(props.inputOrdersTopic(), "O9", "p2", "OrderPaid", t0 + 120_000, null);
        waitTopicRecord(props.outputTopic(AnalyticsTopics.STATUS_COUNTS),
                r -> "PAID".equals(r.key()) && "2".equals(r.value()), "status PAID=2 после recovery");
        log.info("Task36 recovery OK: state store восстановлен из changelog");
    }

    // ==================== произведение событий ====================

    private static void produceOrder(String topic, String orderId, String productId,
                                     String type, long occurredAtMs, String amount) {
        String jsonStr = String.format(
                "{\"eventId\":\"%s-e1\",\"eventType\":\"%s\",\"eventVersion\":1,"
                        + "\"occurredAt\":\"%s\",\"correlationId\":\"%s\","
                        + "\"payload\":{\"orderId\":\"%s\",\"productId\":\"%s\",\"customerId\":\"c-1\"%s}}",
                orderId, type, Instant.ofEpochMilli(occurredAtMs).toString(), orderId,
                orderId, productId, amount == null ? "" : ",\"amount\":" + amount);
        producer.send(new ProducerRecord<>(topic, orderId, jsonStr));
    }

    private static void producePayment(String topic, String paymentId, String productId,
                                       long occurredAtMs, String amount) {
        String jsonStr = String.format(
                "{\"eventId\":\"%s-e1\",\"eventType\":\"PaymentCompleted\",\"eventVersion\":1,"
                        + "\"occurredAt\":\"%s\",\"correlationId\":\"%s\","
                        + "\"payload\":{\"paymentId\":\"%s\",\"orderId\":\"O-%s\",\"productId\":\"%s\","
                        + "\"amount\":%s}}",
                paymentId, Instant.ofEpochMilli(occurredAtMs).toString(), paymentId,
                paymentId, paymentId, productId, amount);
        producer.send(new ProducerRecord<>(topic, paymentId, jsonStr));
    }

    // ==================== ожидание ====================

    private static JsonNode waitProductStats(String productId, long orderCount, long paidCount,
                                             BigDecimal paidTotal, long minOffset) throws Exception {
        String topic = props.outputTopic(AnalyticsTopics.PRODUCT_STATS);
        long deadline = System.currentTimeMillis() + 90_000;
        while (System.currentTimeMillis() < deadline) {
            Optional<JsonNode> latest = latestValue(consumeAll(topic), productId, minOffset);
            if (latest.isPresent()
                    && latest.get().path("orderCount").asLong(-1) == orderCount
                    && latest.get().path("paidCount").asLong(-1) == paidCount
                    && latest.get().path("paidTotal").decimalValue().compareTo(paidTotal) == 0) {
                return latest.get();
            }
            Thread.sleep(500);
        }
        throw new AssertionError("product.stats[" + productId + "] = ("
                + orderCount + ", " + paidCount + ", " + paidTotal + ") не найден за 90 с");
    }

    private static void waitTopicRecord(String topic,
                                        java.util.function.Predicate<ConsumerRecord<String, String>> match,
                                        String what) throws Exception {
        long deadline = System.currentTimeMillis() + 60_000;
        while (System.currentTimeMillis() < deadline) {
            if (consumeAll(topic).stream().anyMatch(match)) {
                return;
            }
            Thread.sleep(500);
        }
        throw new AssertionError("Не дождались в " + topic + ": " + what);
    }

    private static void waitForStoreCondition(
            java.util.function.Predicate<Map<String, Object>> condition, String what) throws Exception {
        long deadline = System.currentTimeMillis() + 90_000;
        while (System.currentTimeMillis() < deadline) {
            if (condition.test(manager.stateSnapshot())) {
                return;
            }
            Thread.sleep(500);
        }
        throw new AssertionError("Не дождались состояния store: " + what);
    }

    // ==================== чтение топиков ====================

    /** Все записи топика от earliest (свой groupId — не мешаем Streams). */
    private static List<ConsumerRecord<String, String>> consumeAll(String topic) {
        Properties cp = new Properties();
        cp.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        cp.put(ConsumerConfig.GROUP_ID_CONFIG, "task36-waiter-" + System.nanoTime());
        cp.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        cp.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        cp.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        cp.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(cp)) {
            List<TopicPartition> partitions = new ArrayList<>();
            for (int i = 0; i < 3; i++) {
                partitions.add(new TopicPartition(topic, i));
            }
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            List<ConsumerRecord<String, String>> out = new ArrayList<>();
            for (ConsumerRecord<String, String> r : consumer.poll(Duration.ofMillis(2_000))) {
                out.add(r);
            }
            for (ConsumerRecord<String, String> r : consumer.poll(Duration.ofMillis(1_000))) {
                out.add(r);
            }
            return out;
        }
    }

    private static Map<TopicPartition, Long> endOffsets(String topic) {
        Properties cp = new Properties();
        cp.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        cp.put(ConsumerConfig.GROUP_ID_CONFIG, "task36-endo-" + System.nanoTime());
        cp.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        cp.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(cp)) {
            List<TopicPartition> partitions = new ArrayList<>();
            for (int i = 0; i < 3; i++) {
                partitions.add(new TopicPartition(topic, i));
            }
            return consumer.endOffsets(partitions);
        }
    }

    private static Optional<JsonNode> latestValue(List<ConsumerRecord<String, String>> records,
                                                  String key, long minOffset) {
        return records.stream()
                .filter(r -> key.equals(r.key()) && r.offset() >= minOffset)
                .max(Comparator.comparingLong(ConsumerRecord::offset))
                .map(r -> {
                    try {
                        return json.readTree(r.value());
                    } catch (Exception e) {
                        throw new AssertionError("bad json in " + key + ": " + r.value(), e);
                    }
                });
    }

    /** Changelog-топики, созданные Streams (имя: <appId>-<store>-changelog). */
    private static List<String> changelogTopics() {
        Properties ap = new Properties();
        ap.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        try (Admin admin = Admin.create(ap)) {
            return admin.listTopics().names().get(10, TimeUnit.SECONDS).stream()
                    .filter(n -> n.endsWith("-changelog"))
                    .sorted()
                    .toList();
        } catch (Exception e) {
            return List.of();
        }
    }

    // ==================== снимок state ====================

    @SuppressWarnings("unchecked")
    private static Object storeValue(Map<String, Object> snapshot, String storeName, String key) {
        Object stores = snapshot.get("stores");
        if (!(stores instanceof Map)) {
            return null;
        }
        Object store = ((Map<String, Object>) stores).get(storeName);
        if (!(store instanceof Map)) {
            return null;
        }
        return ((Map<String, Object>) store).get(key);
    }

    private static long asLong(Object v) {
        return v instanceof Number n ? n.longValue() : -1;
    }

    // ==================== утилиты ====================

    private static long alignMinute(long ms) {
        return ms - ms % 60_000;
    }

    static void deleteRecursively(Path dir) {
        if (dir == null || !Files.exists(dir)) {
            return;
        }
        try (Stream<Path> walk = Files.walk(dir)) {
            walk.sorted(Comparator.reverseOrder()).forEach(p -> p.toFile().delete());
        } catch (Exception e) {
            log.warn("Не удалось удалить {}: {}", dir, e.getMessage());
        }
    }
}
