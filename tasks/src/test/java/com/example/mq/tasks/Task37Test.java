package com.example.mq.tasks;

import com.example.mq.analytics.AnalyticsProperties;
import com.example.mq.analytics.streams.AnalyticsTopics;
import com.example.mq.analytics.streams.AnalyticsTopology;
import com.example.mq.analytics.streams.StreamsManager;
import com.example.mq.analytics.streams.StreamsMetrics;
import com.example.mq.analytics.streams.StreamsMetricsState;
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
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Задача 37: Kafka Streams — TimeWindows + late events
 * (docs/learning-map.md, P11).
 *
 * <p>«Окна должны закрываться; late-события — в analytics.late (счётчик),
 * не в агрегаты».
 *
 * <p>Сценарий (тесты ПО ПОРЯДКУ, общее состояние; без Spring):
 * <ol>
 *   <li><b>windowsCloseAfterWatermark</b>: заказы p1/p2 в окне
 *       [t0, t0+60s); «будущие» события (t+70s, t+71s) продвигают
 *       event-time watermark — окно ЗАКРЫТО, в analytics.order.windows
 *       финальная запись: p1=2, p2=2;</li>
 *   <li><b>lateEventsGotoLateTopic</b>: свежий порядок p3 (t+100s)
 *       поднимает watermark p3; событие p3 с t0 (t0 + grace 5 с &lt;
 *       t+100s) — LATE: уходит в analytics.late (оригинальный JSON,
 *       key=orderId), late-счётчик +1, в агрегаты НЕ попадает;</li>
 *   <li><b>lateNotInWindows</b>: p3 в оконном агрегате — только свежее
 *       событие (orderCount=1), late не смещает окна.</li>
 * </ol>
 *
 * <p>Эталон: git show reference/v1.0:analytics-service/src/test/java/com/example/mq/analytics/AnalyticsIntegrationTest.java
 * (тест lateEventsGotoLateTopic).
 */
@Disabled("Задача 37 Kafka Streams (windows + late): включите после выполнения (снять @Disabled — см. docs/learning-prompts.md)")
@Tag("task37")
@Testcontainers
@EnabledIf("com.example.mq.tasks.test.DockerCondition#isDockerAvailable")
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class Task37Test {

    private static final Logger log = LoggerFactory.getLogger(Task37Test.class);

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
        stateDir = Files.createTempDirectory("task37-state");

        props = new AnalyticsProperties();
        props.setApplicationId("task37-" + System.nanoTime());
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

    // ==================== 1. окна ====================

    @Test
    @Order(1)
    void windowsCloseAfterWatermark_finalCountsPerProduct() throws Exception {
        long t = t0;
        // p1 — 2 заказа в [t0, t0+60s), p2 — 1
        produceOrder(props.inputOrdersTopic(), "O1", "p1", "OrderCreated", t, null);
        produceOrder(props.inputOrdersTopic(), "O2", "p1", "OrderCreated", t + 1_000, null);
        produceOrder(props.inputOrdersTopic(), "O3", "p2", "OrderCreated", t + 2_000, null);
        producePayment(props.inputPaymentsTopic(), "P1", "p1", t + 3_000, "100.50");
        // «будущие» события продвигают watermark — окно [t0, t0+60s) ЗАКРЫТО
        produceOrder(props.inputOrdersTopic(), "O4", "p1", "OrderConfirmed", t + 70_000, null);
        produceOrder(props.inputOrdersTopic(), "O5", "p2", "OrderCreated", t + 71_000, null);

        // финальная запись оконного агрегата (после закрытия окна):
        waitWindowCount("p1", 2);
        waitWindowCount("p2", 1);
        log.info("Task37 windows OK: окно [t0, t0+60s) закрыто, p1=2, p2=1");
    }

    // ==================== 2. late events ====================

    @Test
    @Order(2)
    void lateEventsGotoLateTopic_notInAggregates() throws Exception {
        long t = t0;
        // Свежие события p3: created (t+100s) + payment (t+101s) — watermark p3 поднят
        produceOrder(props.inputOrdersTopic(), "O6", "p3", "OrderCreated", t + 100_000, null);
        producePayment(props.inputPaymentsTopic(), "P2", "p3", t + 101_000, "42.00");
        // Опоздавшее: p3 с t0 (t0 + grace 5 с < t+100s) -> LATE
        produceOrder(props.inputOrdersTopic(), "O7", "p3", "OrderCreated", t, null);

        // late-событие в analytics.late (оригинальный JSON, key = orderId)
        waitTopicRecord(props.outputTopic(AnalyticsTopics.LATE),
                r -> "O7".equals(r.key()) && r.value().contains("\"orderId\":\"O7\""),
                "O7 в analytics.late");
        // «остывание»: своевременное O6 НЕ в late
        Thread.sleep(1_500);
        assertThat(consumeAll(props.outputTopic(AnalyticsTopics.LATE)).stream()
                .anyMatch(r -> "O6".equals(r.key())))
                .as("своевременное O6 не ушло в late").isFalse();

        // p3: учтён ТОЛЬКО O6 (orderCount=1; late O7 не засчитан)
        waitProductStats("p3", 1, 1, new BigDecimal("42.00"));
        assertThat(state.lateTotal()).as("late-счётчик > 0").isGreaterThan(0);
        log.info("Task37 late OK: p3 учтён без late-события, lateTotal={}", state.lateTotal());
    }

    // ==================== 3. late не в окнах ====================

    @Test
    @Order(3)
    void lateEventNotInWindows_aggregateNotShifted() throws Exception {
        // p3 в оконном агрегате — только свежий O6 (orderCount=1);
        // late O7 не сместил/не удвоил окна
        waitWindowCount("p3", 1);
        // окна p1/p2 из шага 1 не тронуты late-событием
        waitWindowCount("p1", 2);
        log.info("Task37 late-not-in-windows OK");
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

    private static void waitWindowCount(String productId, long expected) throws Exception {
        waitTopicRecord(props.outputTopic(AnalyticsTopics.ORDER_WINDOWS),
                r -> productId.equals(r.key()) && windowOrderCount(r) == expected,
                "order.windows " + productId + "=" + expected);
    }

    private static void waitProductStats(String productId, long orderCount, long paidCount,
                                         BigDecimal paidTotal) throws Exception {
        String topic = props.outputTopic(AnalyticsTopics.PRODUCT_STATS);
        long deadline = System.currentTimeMillis() + 90_000;
        while (System.currentTimeMillis() < deadline) {
            List<ConsumerRecord<String, String>> records = consumeAll(topic);
            boolean ok = records.stream()
                    .filter(r -> productId.equals(r.key()))
                    .map(r -> {
                        try {
                            return json.readTree(r.value());
                        } catch (Exception e) {
                            return null;
                        }
                    })
                    .anyMatch(n -> n != null
                            && n.path("orderCount").asLong(-1) == orderCount
                            && n.path("paidCount").asLong(-1) == paidCount
                            && n.path("paidTotal").decimalValue().compareTo(paidTotal) == 0);
            if (ok) {
                return;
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

    /** Все записи топика от earliest (свой groupId — не мешаем Streams). */
    private static List<ConsumerRecord<String, String>> consumeAll(String topic) {
        Properties cp = new Properties();
        cp.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        cp.put(ConsumerConfig.GROUP_ID_CONFIG, "task37-waiter-" + System.nanoTime());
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

    private static long windowOrderCount(ConsumerRecord<String, String> r) {
        try {
            return json.readTree(r.value()).path("orderCount").asLong(-1);
        } catch (Exception e) {
            return -1;
        }
    }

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
