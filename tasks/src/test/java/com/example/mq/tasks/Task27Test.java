package com.example.mq.tasks;

import com.example.mq.common.KafkaConstants;
import com.example.mq.payment.PaymentApplication;
import com.example.mq.payment.simulator.PaymentSimulator;
import com.example.mq.tasks.test.KafkaOps;
import com.example.mq.tasks.test.Prom;
import com.example.mq.tasks.test.Sql;
import com.example.mq.tasks.test.TaskContainers;
import com.example.mq.tasks.test.TestKafkaBroker;
import com.example.mq.tasks.test.TestPostgres;
import com.example.mq.tasks.test.TestProps;
import com.example.mq.tasks.test.Wait;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIf;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Задача 27 Backpressure (docs/learning-map.md): медленный consumer под
 * всплеском нагрузки — без потерь, per-key ordering, backlog «поглощает».
 *
 * <p>Проверки — НАПРЯМУЮ (prometheus-эндпоинт + SQL + Kafka):
 * <ul>
 *   <li>шлюз замедлен (PaymentSimulator.slowDown — «медленный gateway»),
 *       всплеск N заказов: без потерь (все COMPLETED), backlog
 *       накопился (peak mq.consumer.lag &gt; 0) и рассосался до 0;</li>
 *   <li>per-key ordering: OrderCreated → OrderCancelled (один key/
 *       одна партиция) обработаны ПО ПОРЯДКУ: платёж COMPLETED →
 *       REFUNDED (не наоборот), ровно 1 платёж, 1 PaymentRefunded.</li>
 * </ul>
 *
 * <p>Поднято: payment-service (@SpringBootTest, Kafka-режим),
 * concurrency=2 / max-poll-records=20 (конфиг backpressure), быстрый
 * сэмплинг lag.
 */
@Disabled("Задача 27 Backpressure: включите после выполнения (снять @Disabled — см. docs/learning-prompts.md)")
@Tag("task27")
@EnabledIf("com.example.mq.tasks.test.DockerCondition#isDockerAvailable")
@SpringBootTest(classes = PaymentApplication.class,
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class Task27Test {

    private static final int BURST = 30;
    private static final long GATEWAY_DELAY_MS = 100;

    private static final ObjectMapper MAPPER = new ObjectMapper()
            .findAndRegisterModules()
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry registry) {
        TestProps.db(registry, TaskContainers.pg("paymentdb", "test-postgres-init.sql"), "paymentdb");
        TestProps.kafka(registry, TaskContainers.kafka());
    }

    @Autowired
    private TestRestTemplate rest; // к payment-service (prometheus + симулятор)

    @Autowired
    private PaymentSimulator simulator;

    @AfterAll
    static void tearDown() {
        TaskContainers.close();
    }

    @Test
    void slowConsumer_backlogBuildsAndDrains_noLoss() {
        TestPostgres pg = TaskContainers.pg("paymentdb", "test-postgres-init.sql");
        TestKafkaBroker kafka = TaskContainers.kafka();
        String bootstrap = kafka.bootstrapServers();

        simulator.slowDown(GATEWAY_DELAY_MS);
        try (Producer<String, String> producer = producer(bootstrap)) {
            List<UUID> orderIds = new ArrayList<>();
            for (int i = 0; i < BURST; i++) {
                UUID orderId = UUID.randomUUID();
                orderIds.add(orderId);
                KafkaOps.send(producer, KafkaConstants.ORDERS_EVENTS_TOPIC,
                        orderId.toString(), orderCreatedEnvelope(orderId, "t27-customer-" + i),
                        Map.of(KafkaConstants.EVENT_TYPE_HEADER,
                                KafkaConstants.EVENT_ORDER_CREATED));
            }
            // consumer успевает ~10 платежей/с (2 потока × 100 мс);
            // producer публикует быстрее — backlog обязан накопиться
            double maxLag = 0;
            long deadline = System.nanoTime() + Duration.ofSeconds(180).toNanos();
            while (System.nanoTime() < deadline
                    && completedCount(pg, orderIds) < BURST) {
                maxLag = Math.max(maxLag, lag());
                sleep(300);
            }
            maxLag = Math.max(maxLag, lag());
            assertThat(completedCount(pg, orderIds))
                    .as("потери: после всплеска %d медленных заказов COMPLETED=%d "
                            + "(backpressure: сообщения копятся в broker'е и доставляются "
                            + "повторно, ничего не теряется) — смотри логи payment-service",
                            BURST, completedCount(pg, orderIds))
                    .isEqualTo(BURST);
            assertThat(maxLag)
                    .as("backlog должен был накопиться (пиковый mq_consumer_lag > 0: "
                            + "producer быстрее медленного consumer'а) — факт: %.2f", maxLag)
                    .isGreaterThanOrEqualTo(1);
            Wait.untilTrue(Duration.ofSeconds(60), Duration.ofMillis(500),
                    () -> lag() <= 0,
                    "mq_consumer_lag должно рассосаться до 0: consumer догнал всплеск "
                            + "(задача 26/27: сэмплинер lag) — факт: %.2f", lag());
        } finally {
            simulator.clearSlowDown();
        }
    }

    @Test
    void perKeyOrdering_createdThenCancelled_processedInOrder() {
        TestPostgres pg = TaskContainers.pg("paymentdb", "test-postgres-init.sql");
        TestKafkaBroker kafka = TaskContainers.kafka();
        String bootstrap = kafka.bootstrapServers();
        UUID orderId = UUID.randomUUID();
        String cid = "t27-correlation-" + orderId;

        try (Producer<String, String> producer = producer(bootstrap)) {
            // одна партиция (один key): OrderCreated ДО OrderCancelled
            KafkaOps.send(producer, KafkaConstants.ORDERS_EVENTS_TOPIC,
                    orderId.toString(), orderCreatedEnvelope(orderId, "t27-customer-order"),
                    Map.of(KafkaConstants.EVENT_TYPE_HEADER,
                            KafkaConstants.EVENT_ORDER_CREATED));
        }
        Wait.untilTrue(Duration.ofSeconds(60), Duration.ofSeconds(1),
                () -> "COMPLETED".equals(paymentStatus(pg, orderId)),
                "платёж заказа %s не стал COMPLETED (OrderCreated должен обработаться "
                        + "первым — задача 10/15) — смотри логи payment-service",
                orderId);

        try (Producer<String, String> producer = producer(bootstrap)) {
            KafkaOps.send(producer, KafkaConstants.ORDERS_EVENTS_TOPIC,
                    orderId.toString(), orderCancelledEnvelope(orderId, cid),
                    Map.of(KafkaConstants.EVENT_TYPE_HEADER,
                            KafkaConstants.EVENT_ORDER_CANCELLED));
        }
        Wait.untilTrue(Duration.ofSeconds(60), Duration.ofSeconds(1),
                () -> "REFUNDED".equals(paymentStatus(pg, orderId)),
                "платёж заказа %s не стал REFUNDED: OrderCancelled (та же партиция) "
                        + "должен обработаться ПОСЛЕ OrderCreated — per-key ordering "
                        + "(задачи 11/12: key=orderId, один consumer на партицию, "
                        + "sequential processing) — смотри логи payment-service",
                orderId);

        // ровно 1 платёж, ровно 1 PaymentRefunded
        assertThat(paymentCount(pg, orderId))
                .as("заказ %s: ровно 1 платёж (создан и refunded, без дублей)", orderId)
                .isEqualTo(1);
        List<ConsumerRecord<String, String>> all = KafkaOps.readAllSettled(
                bootstrap, KafkaConstants.PAYMENTS_EVENTS_TOPIC,
                "task27-count-" + UUID.randomUUID(), Duration.ofSeconds(20));
        long refunded = all.stream()
                .filter(r -> orderId.equals(r.key())
                        && KafkaConstants.EVENT_PAYMENT_REFUNDED
                        .equals(KafkaOps.header(r, KafkaConstants.EVENT_TYPE_HEADER)))
                .count();
        assertThat(refunded)
                .as("заказ %s: ровно 1 PaymentRefunded в payments.events", orderId)
                .isEqualTo(1);
    }

    // ============================ ХЕЛПЕРЫ ============================

    private String prom() {
        return rest.getForObject("/actuator/prometheus", String.class);
    }

    private double lag() {
        return Prom.sum(prom(), "mq_consumer_lag", Map.of("service", "payment-service"));
    }

    private static int completedCount(TestPostgres pg, List<UUID> orderIds) {
        int count = 0;
        for (UUID id : orderIds) {
            if ("COMPLETED".equals(paymentStatus(pg, id))) {
                count++;
            }
        }
        return count;
    }

    private static void sleep(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static String orderCreatedEnvelope(UUID orderId, String customerId) {
        ObjectNode root = MAPPER.createObjectNode();
        root.put("eventId", UUID.randomUUID().toString());
        root.put("eventType", KafkaConstants.EVENT_ORDER_CREATED);
        root.put("eventVersion", 4);
        root.put("occurredAt", java.time.Instant.now().toString());
        root.put("correlationId", "t27-correlation-" + orderId);
        ObjectNode payload = root.putObject("payload");
        payload.put("orderId", orderId.toString());
        payload.put("customerId", customerId);
        payload.put("amount", new BigDecimal("25.00"));
        payload.put("productId", "product-1");
        payload.put("quantity", 1);
        try {
            return MAPPER.writeValueAsString(root);
        } catch (com.fasterxml.jackson.core.JsonProcessingException e) {
            throw new IllegalStateException(e);
        }
    }

    private static String orderCancelledEnvelope(UUID orderId, String cid) {
        ObjectNode root = MAPPER.createObjectNode();
        root.put("eventId", UUID.randomUUID().toString());
        root.put("eventType", KafkaConstants.EVENT_ORDER_CANCELLED);
        root.put("eventVersion", 1);
        root.put("occurredAt", java.time.Instant.now().toString());
        root.put("correlationId", cid);
        ObjectNode payload = root.putObject("payload");
        payload.put("orderId", orderId.toString());
        try {
            return MAPPER.writeValueAsString(root);
        } catch (com.fasterxml.jackson.core.JsonProcessingException e) {
            throw new IllegalStateException(e);
        }
    }

    private static Producer<String, String> producer(String bootstrap) {
        return new KafkaProducer<>(Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap,
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.ACKS_CONFIG, "all"));
    }

    private static String paymentStatus(TestPostgres pg, UUID orderId) {
        return (String) Sql.one(pg.jdbcUrlFor("paymentdb"), pg.username(), pg.password(),
                "SELECT status FROM payments WHERE order_id = ?", orderId);
    }

    private static int paymentCount(TestPostgres pg, UUID orderId) {
        return Sql.count(pg.jdbcUrlFor("paymentdb"), pg.username(), pg.password(),
                "SELECT count(*) FROM payments WHERE order_id = ?", orderId);
    }
}
