package com.example.mq.tasks;

import com.example.mq.common.KafkaConstants;
import com.example.mq.payment.PaymentApplication;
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
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Задача 26 ConsumerLag (docs/learning-map.md): lag consumer'а в метриках.
 *
 * <p>Проверки — НАПРЯМУЮ (prometheus-эндпоинт + SQL):
 * <ul>
 *   <li>listener остановлен (KafkaListenerEndpointRegistry — «упал
 *       процесс»), опубликованы N OrderCreated →
 *       mq.consumer.lag{service=payment-service} растёт до N
 *       (KafkaLagSampler: endOffset − committedOffset, @Scheduled);</li>
 *   <li>mq.consumer.active = 0, пока consumer мёртв, и снова > 0 после
 *       запуска;</li>
 *   <li>listener запущен → lag падает до 0 (consumer «догнал»),
 *       потерь нет: N платёжей COMPLETED, по 1 на заказ.</li>
 * </ul>
 *
 * <p>Поднято: payment-service (@SpringBootTest, Kafka-режим), быстрый
 * интервал сэмплинга lag (app.mq.metrics.sampler-interval=500).
 */
@Disabled("Задача 26 ConsumerLag: включите после выполнения (снять @Disabled — см. docs/learning-prompts.md)")
@Tag("task26")
@EnabledIf("com.example.mq.tasks.test.DockerCondition#isDockerAvailable")
@SpringBootTest(classes = PaymentApplication.class,
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class Task26Test {

    private static final int N = 5;

    private static final ObjectMapper MAPPER = new ObjectMapper()
            .findAndRegisterModules()
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry registry) {
        TestProps.db(registry, TaskContainers.pg("paymentdb", "test-postgres-init.sql"), "paymentdb");
        TestProps.kafka(registry, TaskContainers.kafka());
    }

    @Autowired
    private TestRestTemplate rest; // к payment-service (prometheus)

    @Autowired
    private KafkaListenerEndpointRegistry registry;

    @AfterAll
    static void tearDown() {
        TaskContainers.close();
    }

    @Test
    void consumerStopped_lagGrowsToN_andDrainsToZero_withoutLoss() throws Exception {
        TestPostgres pg = TaskContainers.pg("paymentdb", "test-postgres-init.sql");
        TestKafkaBroker kafka = TaskContainers.kafka();
        String bootstrap = kafka.bootstrapServers();

        MessageListenerContainer container = containerForGroup(
                KafkaConstants.PAYMENTS_CONSUMER_GROUP);

        // 0) baseline: lag = 0 (consumer работает, всё обработано)
        Wait.untilTrue(Duration.ofSeconds(30), Duration.ofMillis(500),
                () -> Prom.sum(prom(), "mq_consumer_lag",
                        Map.of("service", "payment-service")) <= 0,
                "baseline: mq_consumer_lag{service=payment-service} должно быть 0 — "
                        + "сэмплинер lag'а должен работать ДО сценария (задача 26: "
                        + "KafkaLagSampler — @Scheduled, endOffset - committedOffset)");

        List<UUID> orderIds = new java.util.ArrayList<>();
        container.stop();
        try (Producer<String, String> producer = producer(bootstrap)) {
            for (int i = 0; i < N; i++) {
                UUID orderId = UUID.randomUUID();
                orderIds.add(orderId);
                KafkaOps.send(producer, KafkaConstants.ORDERS_EVENTS_TOPIC,
                        orderId.toString(), orderCreatedEnvelope(orderId, "t26-customer-" + i),
                        Map.of(KafkaConstants.EVENT_TYPE_HEADER,
                                KafkaConstants.EVENT_ORDER_CREATED));
            }
        }
        try {
            // 1) consumer мёртв: lag растёт до N (записи копились в broker'е)
            Wait.untilTrue(Duration.ofSeconds(60), Duration.ofSeconds(1),
                    () -> Prom.sum(prom(), "mq_consumer_lag",
                            Map.of("service", "payment-service")) >= N,
                    "mq_consumer_lag{service=payment-service} должно стать >= %d: "
                            + "consumer остановлен, N записей в orders.events "
                            + "(задача 26: KafkaLagSampler через AdminClient — "
                            + "endOffset - committedOffset по партициям) — факт: %s",
                    N, lag());

            // 2) активные consumer'ы = 0
            Wait.untilTrue(Duration.ofSeconds(15), Duration.ofMillis(500),
                    () -> Prom.sum(prom(), "mq_consumer_active",
                            Map.of("service", "payment-service")) <= 0,
                    "mq_consumer_active{service=payment-service} должно быть 0: "
                            + "group payments-group не имеет участников "
                            + "(задача 26: active consumers из describeConsumerGroups)");

            // ничего не обработано, пока consumer мёртв
            Thread.sleep(1500);
            for (UUID id : orderIds) {
                assertThat(paymentStatus(pg, id))
                        .as("consumer остановлен — платёж по заказу %s ещё не создан",
                                id)
                        .isNull();
            }
        } finally {
            container.start(); // 3) consumer возобновлён
        }

        // 4) lag падает до 0 («догнал») и потерь нет
        Wait.untilTrue(Duration.ofSeconds(60), Duration.ofSeconds(1),
                () -> Prom.sum(prom(), "mq_consumer_lag",
                        Map.of("service", "payment-service")) <= 0,
                "mq_consumer_lag должно вернуться к 0 после запуска consumer'а "
                        + "(задача 26: consumer дочитывает накопленное) — факт: %s",
                lag());
        Wait.untilTrue(Duration.ofSeconds(60), Duration.ofSeconds(1),
                () -> orderIds.stream().allMatch(id ->
                        "COMPLETED".equals(paymentStatus(pg, id))),
                "потери: не все %d заказов COMPLETED после возобновления consumer'а "
                        + "(at-least-once: накопленное доставляется повторно, "
                        + "задачи 12/13) — смотри логи payment-service", N);
        for (UUID id : orderIds) {
            assertThat(paymentCount(pg, id))
                    .as("ровно 1 платёж по заказу %s (без дублей после рестарта)", id)
                    .isEqualTo(1);
        }
    }

    // ============================ ХЕЛПЕРЫ ============================

    private String prom() {
        return rest.getForObject("/actuator/prometheus", String.class);
    }

    private double lag() {
        return Prom.sum(prom(), "mq_consumer_lag", Map.of("service", "payment-service"));
    }

    private MessageListenerContainer containerForGroup(String groupId) {
        return registry.getListenerContainers().stream()
                .filter(c -> groupId.equals(c.getGroupId()))
                .findFirst()
                .orElseThrow(() -> new AssertionError(
                        "нет listener-контейнера с groupId=" + groupId
                                + " (@KafkaListener на orders.events — задача 12)"));
    }

    /** Конверт OrderCreated v4 (текущая версия — codec-совместимый формат). */
    private static String orderCreatedEnvelope(UUID orderId, String customerId) {
        ObjectNode root = MAPPER.createObjectNode();
        root.put("eventId", UUID.randomUUID().toString());
        root.put("eventType", KafkaConstants.EVENT_ORDER_CREATED);
        root.put("eventVersion", 4);
        root.put("occurredAt", java.time.Instant.now().toString());
        root.put("correlationId", "t26-correlation-" + orderId);
        ObjectNode payload = root.putObject("payload");
        payload.put("orderId", orderId.toString());
        payload.put("customerId", customerId);
        payload.put("amount", new BigDecimal("50.00"));
        payload.put("productId", "product-1");
        payload.put("quantity", 1);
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
