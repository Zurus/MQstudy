package com.example.mq.analytics;

import com.example.mq.analytics.streams.AnalyticsTopics;
import com.example.mq.analytics.streams.AnalyticsTopology;
import com.example.mq.analytics.streams.StreamsManager;
import com.example.mq.analytics.streams.StreamsMetrics;
import com.example.mq.analytics.streams.StreamsMetricsState;
import com.example.mq.analytics.test.DockerCondition;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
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
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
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
 * Этап 16: Kafka Streams end-to-end на реальной Kafka (Testcontainers).
 *
 * <p>Сквозной сценарий (тесты идут ПО ПОРЯДКУ, общее состояние):
 * <ol>
 *   <li><b>statefulAggregation</b> — простая stream-обработка и
 *       stateful-агрегаты: заказы/платежи -> counts/sums в state store
 *       (RocksDB) и outgoing-топики статистики;</li>
 *   <li><b>lateEventsGotoLateTopic</b> — событие, опоздавшее относительно
 *       per-product watermark, уходит в analytics.late и НЕ попадает в
 *       агрегаты;</li>
 *   <li><b>replayRecomputesSameStats</b> — offsets -> earliest + вычистить
 *       stateDir + рестарт: count/sum-агрегаты пересчитываются с нуля и дают
 *       ТОТ ЖЕ результат (без «смаза»);</li>
 *   <li><b>stateRecoveryFromChangelog</b> — вычистить stateDir (consumer
 *       group и changelog НЕ трогать) и рестарт: store восстанавливается из
 *       changelog-топиков (KIP-217), статистика не теряется.</li>
 * </ol>
 *
 * <p>Spring-контекст здесь не поднимаем: собираем компоненты вручную
 * (тот же граф, что и в @SpringBootApplication) — тест про то, как работает
 * topology, а не про Spring-вайринг.
 */
@Testcontainers
@EnabledIf("com.example.mq.analytics.test.DockerCondition#isDockerAvailable")
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class AnalyticsIntegrationTest {

    private static final Logger log = LoggerFactory.getLogger(AnalyticsIntegrationTest.class);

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
        stateDir = Files.createTempDirectory("analytics-it-state");

        props = new AnalyticsProperties();
        props.setApplicationId("it-analytics-" + System.nanoTime());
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

    // ==================== 1. простая обработка + stateful-агрегаты ====================

    @Test
    @Order(1)
    @DisplayName("События -> stateful-агрегаты: counts/sums в RocksDB store и outgoing-топики")
    void statefulAggregation() throws Exception {
        long t = t0;
        // Заказы: p1 — 2 created + paid + confirmed, p2 — 2 created
        produceOrder(props.inputOrdersTopic(), "O1", "p1", "OrderCreated", t, null);
        produceOrder(props.inputOrdersTopic(), "O2", "p1", "OrderCreated", t + 1_000, null);
        produceOrder(props.inputOrdersTopic(), "O3", "p2", "OrderCreated", t + 2_000, null);
        produceOrder(props.inputOrdersTopic(), "O4", "p1", "OrderPaid", t + 3_000, null);
        // «Будущие» события закрывают окно [t0, t0+60s) для оконных агрегатов:
        // watermark оконного store продвигают ТОЛЬКО OrderCreated (в store попадают
        // они), поэтому закрывающий штрих — новый created-заказ p2.
        produceOrder(props.inputOrdersTopic(), "O5", "p1", "OrderConfirmed", t + 70_000, null);
        produceOrder(props.inputOrdersTopic(), "O6", "p2", "OrderCreated", t + 71_000, null);
        // Платежи
        producePayment(props.inputPaymentsTopic(), "P1", "p1", t + 4_000, "100.50");
        producePayment(props.inputPaymentsTopic(), "P2", "p2", t + 5_000, "250.00");

        // --- product.stats: p1 {orders=2, paid=1, paidTotal=100.50}, p2 {2, 1, 250.00} ---
        JsonNode p1 = waitProductStats("p1", 2, 1, new BigDecimal("100.50"));
        JsonNode p2 = waitProductStats("p2", 2, 1, new BigDecimal("250.00"));
        assertThat(p1).as("p1 статистика посчитана").isNotNull();
        assertThat(p2).as("p2 статистика посчитана").isNotNull();

        // --- paid.total: TOTAL = 350.50 ---
        waitTopicRecord(props.outputTopic(AnalyticsTopics.PAID_TOTAL),
                r -> "TOTAL".equals(r.key())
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

        // --- оконный агрегат: p1 и p2 по 2 заказа в окне, начинающемся с t0 ---
        waitTopicRecord(props.outputTopic(AnalyticsTopics.ORDER_WINDOWS),
                r -> "p1".equals(r.key()) && windowOrderCount(r) == 2, "order.windows p1=2");
        waitTopicRecord(props.outputTopic(AnalyticsTopics.ORDER_WINDOWS),
                r -> "p2".equals(r.key()) && windowOrderCount(r) == 2, "order.windows p2=2");

        // --- метрики: input/output/state-size/changelog ---
        assertThat(state.inputTotal()).as("входящих событий: 8").isEqualTo(8);
        assertThat(state.outputTotal()).as("исходящие записи статистики были").isGreaterThan(0);
        assertThat(metrics.stateEntriesTotal())
                .as("записи в state store (RocksDB) есть").isGreaterThan(0);
        assertThat(changelogTopics()).as("changelog-топики stores созданы (KIP-217)").isNotEmpty();
        log.info("statefulAggregation OK: p1={}, p2={}", p1, p2);
    }

    // ==================== 2. late-события ====================

    @Test
    @Order(2)
    @DisplayName("Опоздавшее событие -> analytics.late, в агрегаты не попадает")
    void lateEventsGotoLateTopic() throws Exception {
        long t = t0;
        // Свежие события p3: created (t+100s) + payment (t+101s) — watermark p3 поднят
        produceOrder(props.inputOrdersTopic(), "O7", "p3", "OrderCreated", t + 100_000, null);
        producePayment(props.inputPaymentsTopic(), "P3", "p3", t + 101_000, "42.00");
        // Опоздавшее: p3 с t0 (t0 + grace 5с < t+100s) -> LATE
        produceOrder(props.inputOrdersTopic(), "O8", "p3", "OrderCreated", t, null);

        // Late-событие попало в late-топик (оригинальный JSON, key = orderId)
        waitTopicRecord(props.outputTopic(AnalyticsTopics.LATE),
                r -> "O8".equals(r.key()) && r.value().contains("\"orderId\":\"O8\""),
                "O8 в analytics.late");
        // Даём late-топику «остыть» и проверяем, что своевременное O7 НЕ в late
        Thread.sleep(1_500);
        assertThat(consumeAll(props.outputTopic(AnalyticsTopics.LATE)).stream()
                .anyMatch(r -> "O7".equals(r.key())))
                .as("своевременное O7 не ушло в late").isFalse();

        // p3: учтён ТОЛЬКО O7 (orderCount=1; если бы O8 засчитали — было бы 2)
        JsonNode p3 = waitProductStats("p3", 1, 1, new BigDecimal("42.00"));
        assertThat(p3).as("p3 статистика без late-события").isNotNull();
        assertThat(state.lateTotal()).as("late-счётчик > 0").isGreaterThan(0);
        log.info("lateEvents OK: p3={}, lateTotal={}", p3, state.lateTotal());
    }

    // ==================== 3. replay ====================

    @Test
    @Order(3)
    @DisplayName("Replay: offsets->earliest + чистый stateDir -> та же статистика (без смаза)")
    void replayRecomputesSameStats() throws Exception {
        String statsTopic = props.outputTopic(AnalyticsTopics.PRODUCT_STATS);
        long minNewOffset = endOffsets(statsTopic).values().stream().mapToLong(Long::longValue).max().orElse(0L);
        long inputBefore = state.inputTotal();

        manager.replay();

        // Пересчёт с нуля завершён: В НОВЫХ записях (после replay) p1 те же значения,
        // а не удвоенные: {2, 1, 100.50}
        waitNewProductStats(statsTopic, minNewOffset, "p1", 2, 1, new BigDecimal("100.50"));
        waitNewProductStats(statsTopic, minNewOffset, "p2", 2, 1, new BigDecimal("250.00"));
        waitForStoreCondition(
                snapshot -> asLong(storeValue(snapshot, AnalyticsTopics.STORE_PRODUCT_ORDER_COUNTS, "p1")) == 2
                        && asLong(storeValue(snapshot, AnalyticsTopics.STORE_PRODUCT_ORDER_COUNTS, "p3")) == 1
                        && asLong(storeValue(snapshot, AnalyticsTopics.STORE_ORDER_STATUS_COUNTS, "CREATED")) == 4,
                "store после replay: p1=2, p3=1, CREATED=4 (не 4/2/8)");
        assertThat(state.inputTotal())
                .as("после replay обработано всех событий ещё раз (мин. +10)")
                .isGreaterThanOrEqualTo(inputBefore + 10);
        log.info("replay OK: offsets->earliest + чистый stateDir -> статистика прежняя");
    }

    // ==================== 4. recovery из changelog ====================

    @Test
    @Order(4)
    @DisplayName("Recovery: stateDir вычищен, consumer group + changelog остались -> store восстановлен")
    void stateRecoveryFromChangelog() throws Exception {
        // Останавливаем (offsets закоммичены), вычищаем stateDir
        manager.stop();
        deleteRecursively(stateDir);
        manager.start();

        // Store восстановлен из changelog-топиков — состояние то же, что до «сбоя»:
        waitForStoreCondition(
                snapshot -> asLong(storeValue(snapshot, AnalyticsTopics.STORE_PRODUCT_ORDER_COUNTS, "p1")) == 2
                        && asLong(storeValue(snapshot, AnalyticsTopics.STORE_PRODUCT_ORDER_COUNTS, "p3")) == 1
                        && asLong(storeValue(snapshot, AnalyticsTopics.STORE_ORDER_STATUS_COUNTS, "CREATED")) == 4,
                "store восстановлен из changelog: p1=2, p3=1, CREATED=4");
        waitForStoreCondition(
                snapshot -> {
                    Object paid = storeValue(snapshot, AnalyticsTopics.STORE_PAID_TOTAL, "TOTAL");
                    return paid instanceof BigDecimal b && b.compareTo(new BigDecimal("350.50")) == 0;
                },
                "paid-total восстановлен: TOTAL=350.50");
        // И поток жив: новое событие продолжает учитываться (PAID -> 2)
        produceOrder(props.inputOrdersTopic(), "O9", "p2", "OrderPaid", t0 + 120_000, null);
        waitTopicRecord(props.outputTopic(AnalyticsTopics.STATUS_COUNTS),
                r -> "PAID".equals(r.key()) && "2".equals(r.value()), "status PAID=2 после recovery");
        log.info("recovery OK: state store восстановлен из changelog, обработка продолжается");
    }

    // ==================== произведение событий ====================

    private static void produceOrder(String topic, String orderId, String productId,
                                     String type, long occurredAtMs, String amount) {
        String json = String.format(
                "{\"eventId\":\"%s-e1\",\"eventType\":\"%s\",\"eventVersion\":1,"
                        + "\"occurredAt\":\"%s\",\"correlationId\":\"%s\","
                        + "\"payload\":{\"orderId\":\"%s\",\"productId\":\"%s\",\"customerId\":\"c-1\"%s}}",
                orderId, type, Instant.ofEpochMilli(occurredAtMs).toString(), orderId,
                orderId, productId, amount == null ? "" : ",\"amount\":" + amount);
        producer.send(new ProducerRecord<>(topic, orderId, json));
    }

    private static void producePayment(String topic, String paymentId, String productId,
                                       long occurredAtMs, String amount) {
        String json = String.format(
                "{\"eventId\":\"%s-e1\",\"eventType\":\"PaymentCompleted\",\"eventVersion\":1,"
                        + "\"occurredAt\":\"%s\",\"correlationId\":\"%s\","
                        + "\"payload\":{\"paymentId\":\"%s\",\"orderId\":\"O-%s\",\"productId\":\"%s\","
                        + "\"amount\":%s}}",
                paymentId, Instant.ofEpochMilli(occurredAtMs).toString(), paymentId,
                paymentId, paymentId, productId, amount);
        producer.send(new ProducerRecord<>(topic, paymentId, json));
    }

    // ==================== ожидание ====================

    /** Ждём product.stats по ключу с ожидаемыми значениями (любая запись с такого key). */
    private static JsonNode waitProductStats(String productId, long orderCount, long paidCount,
                                             BigDecimal paidTotal) throws Exception {
        return waitNewProductStats(props.outputTopic(AnalyticsTopics.PRODUCT_STATS), 0L,
                productId, orderCount, paidCount, paidTotal);
    }

    /** Ждём запись product.stats с offset >= minOffset (после replay — только «свежие»). */
    private static JsonNode waitNewProductStats(String topic, long minOffset, String productId,
                                                long orderCount, long paidCount, BigDecimal paidTotal)
            throws Exception {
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
                + orderCount + ", " + paidCount + ", " + paidTotal + ") не найден за 90с");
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

    /** Ждём условие на снимке state store (queryable stores). */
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
        cp.put(ConsumerConfig.GROUP_ID_CONFIG, "waiter-" + System.nanoTime());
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
        cp.put(ConsumerConfig.GROUP_ID_CONFIG, "endo-" + System.nanoTime());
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

    /** Последняя запись с ключом (offset >= minOffset) + её JSON-значение. */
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

    private static long windowOrderCount(ConsumerRecord<String, String> r) {
        try {
            return json.readTree(r.value()).path("orderCount").asLong(-1);
        } catch (Exception e) {
            return -1;
        }
    }

    /** Changelog-топики, созданные Streams (имя: <appId>-<store>-changelog). */
    private static List<String> changelogTopics() {
        Properties ap = new Properties();
        ap.put(org.apache.kafka.clients.admin.AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG,
                kafka.getBootstrapServers());
        try (org.apache.kafka.clients.admin.Admin admin = org.apache.kafka.clients.admin.Admin.create(ap)) {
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
            walk.sorted(Comparator.reverseOrder()).forEach(p -> {
                try {
                    Files.delete(p);
                } catch (Exception ignore) {
                    // файл мог быть занят (RocksDB на Windows) — в тесте некритично
                }
            });
        } catch (Exception ignore) {
            // temp-каталог всё равно уберётся
        }
    }
}
