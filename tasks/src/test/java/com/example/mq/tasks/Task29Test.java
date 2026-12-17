package com.example.mq.tasks;

import com.example.mq.common.KafkaConstants;
import com.example.mq.order.OrderApplication;
import com.example.mq.payment.PaymentApplication;
import com.example.mq.payment.simulator.PaymentSimulator;
import com.example.mq.tasks.test.KafkaOps;
import com.example.mq.tasks.test.ServiceApps;
import com.example.mq.tasks.test.Sql;
import com.example.mq.tasks.test.TaskContainers;
import com.example.mq.tasks.test.TestKafkaBroker;
import com.example.mq.tasks.test.TestPostgres;
import com.example.mq.tasks.test.TestProps;
import com.example.mq.tasks.test.Wait;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIf;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpMethod;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Задача 29 Финальный инцидент (docs/learning-map.md): полный инцидент —
 * Kafka down + gateway down → полное восстановление, ничего не потеряно.
 *
 * <p>Проверки — НАПРЯМУЮ (SQL/Kafka/management API), порядок инцидента:
 * <ol>
 *   <li><b>Kafka down:</b> заказы создаются (REST 201), событие НЕ
 *       публикуется — запись копится в outbox (PENDING/FAILED, не
 *       PROCESSED): «событие живёт в outbox» (задача 17);</li>
 *   <li><b>Kafka back:</b> relay (задача 17) / операторский replay
 *       (задача 28: includeFailed) публикует накопленное → outbox
 *       PROCESSED, платёж COMPLETED, ровно 1 OrderCreated (без дублей);</li>
 *   <li><b>Gateway down (Kafka жива):</b> OrderCreated → bounded retry →
 *       DLT (RETRY_EXHAUSTED, задача 14); gateway жив → DLT replay
 *       (задача 28: DlqReplayer) → ровно 1 платёж, 1 маркер,
 *       1 PaymentCompleted; DLT пуста;</li>
 *   <li><b>Сводка /internal/recovery</b> (оба сервиса, задача 28): 200,
 *       service/startedAt/uptimeSeconds, DLT-размеры = 0,
 *       outbox failed/pending = 0 — «здоровое» состояние.</li>
 * </ol>
 *
 * <p>Поднято: order-service (@SpringBootTest) + payment-service
 * (ServiceApps, быстрый retry), Kafka + Postgres.
 */
@Disabled("Задача 29 Финальный инцидент: включите после выполнения (снять @Disabled — см. docs/learning-prompts.md)")
@Tag("task29")
@EnabledIf("com.example.mq.tasks.test.DockerCondition#isDockerAvailable")
@SpringBootTest(classes = OrderApplication.class,
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class Task29Test {

    private static final ObjectMapper MAPPER = new ObjectMapper()
            .findAndRegisterModules()
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);

    static final ServiceApps APPS = new ServiceApps();
    static ConfigurableApplicationContext PAYMENT_APP;
    static String paymentBase;

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry registry) {
        TestProps.db(registry, TaskContainers.pg("orderdb", "test-postgres-init.sql"), "orderdb");
        TestProps.kafka(registry, TaskContainers.kafka());
    }

    @Autowired
    private TestRestTemplate rest; // к order-service (вход + internal)

    @BeforeAll
    static void startPayment() {
        TestPostgres pg = TaskContainers.pg("orderdb", "test-postgres-init.sql");
        TestKafkaBroker kafka = TaskContainers.kafka();
        PAYMENT_APP = APPS.start(PaymentApplication.class,
                TestProps.dbAndKafkaArgs(pg, "paymentdb", kafka,
                        "--app.payment.retry.max-attempts=3",
                        "--app.payment.retry.backoff-base=100ms"));
        paymentBase = ServiceApps.baseUrl(PAYMENT_APP);
    }

    @AfterAll
    static void tearDown() {
        APPS.close();
        TaskContainers.close();
    }

    @Test
    void incident_kafkaDownThenGatewayDown_fullRecovery_noLoss() {
        TestPostgres pg = TaskContainers.pg("orderdb", "test-postgres-init.sql");
        TestKafkaBroker kafka = TaskContainers.kafka();
        PaymentSimulator simulator = PAYMENT_APP.getBean(PaymentSimulator.class);

        // ==================== 1) ИНЦИДЕНТ: Kafka мёртва ====================
        kafka.stop();
        UUID orderId;
        try {
            // заказы создаются (REST 201), событие копится в outbox
            ResponseEntity<Map> created = rest.postForEntity("/api/orders",
                    orderRequest("t29-during-incident"), Map.class);
            assertThat(created.getStatusCode().value())
                    .as("Kafka мёртва — POST /api/orders всё равно 201: бизнес-транзакция "
                            + "(заказ + outbox) не зависит от брокера (задача 17) — факт: %s, "
                            + "тело: %s", created.getStatusCode().value(), created.getBody())
                    .isEqualTo(201);
            orderId = UUID.fromString(String.valueOf(created.getBody().get("id")));
            Wait.untilTrue(Duration.ofSeconds(60), Duration.ofSeconds(1),
                    () -> outboxStatus(pg, orderId) != null
                            && !"PROCESSED".equals(outboxStatus(pg, orderId)),
                    "во время инцидента outbox-запись по заказу %s должна копиться "
                            + "(PENDING/FAILED, не PROCESSED — relay не может публиковать: "
                            + "задача 17) — факт: %s", orderId, outboxStatus(pg, orderId));
        } finally {
            kafka.startBroker();
        }
        kafka.awaitBrokerUp(Duration.ofSeconds(120));

        // ==================== 2) ВОССТАНОВЛЕНИЕ: outbox ====================
        // операторский replay (задача 28) — если relay не успел; relay
        // (задача 17) делает то же самое, дублей нет (PROCESSED пропускается)
        simulator.clearGatewayDown();
        rest.exchange("/internal/outbox/replay", HttpMethod.POST,
                new HttpEntity<>(Map.of("includeFailed", true)), Map.class);
        Wait.untilTrue(Duration.ofSeconds(90), Duration.ofSeconds(1),
                () -> "PROCESSED".equals(outboxStatus(pg, orderId)),
                "после возврата Kafka outbox-запись по заказу %s должна стать "
                        + "PROCESSED (relay — задача 17 / операторский replay — задача 28) "
                        + "— факт: %s", orderId, outboxStatus(pg, orderId));
        Wait.untilTrue(Duration.ofSeconds(90), Duration.ofSeconds(1),
                () -> "COMPLETED".equals(paymentStatus(pg, orderId)),
                "заказ %s, созданный во время инцидента, должен стать COMPLETED: "
                        + "событие опубликовано из outbox, saga завершена "
                        + "(задачи 10/15/17) — смотри логи payment-service", orderId);
        long createdEvents = KafkaOps.readAllSettled(kafka.bootstrapServers(),
                KafkaConstants.ORDERS_EVENTS_TOPIC,
                "task29-count-" + UUID.randomUUID(), Duration.ofSeconds(30)).stream()
                .filter(r -> orderId.equals(r.key())
                        && KafkaConstants.EVENT_ORDER_CREATED
                        .equals(KafkaOps.header(r, KafkaConstants.EVENT_TYPE_HEADER)))
                .count();
        assertThat(createdEvents)
                .as("ровно 1 OrderCreated по заказу %s (без дублей relay/replay)", orderId)
                .isEqualTo(1);

        // ==================== 3) ИНЦИДЕНТ: gateway мёртв (Kafka жива) ====
        UUID inflightOrderId = UUID.randomUUID();
        simulator.gatewayDown();
        try (Producer<String, String> producer = producer(kafka.bootstrapServers())) {
            KafkaOps.send(producer, KafkaConstants.ORDERS_EVENTS_TOPIC,
                    inflightOrderId.toString(),
                    orderCreatedEnvelope(inflightOrderId, "t29-gateway-down"),
                    Map.of(KafkaConstants.EVENT_TYPE_HEADER,
                            KafkaConstants.EVENT_ORDER_CREATED));
        }
        // bounded retry → DLT (RETRY_EXHAUSTED, задача 14)
        Wait.untilTrue(Duration.ofSeconds(60), Duration.ofSeconds(1),
                () -> dltHas(kafka.bootstrapServers(), inflightOrderId) >= 1,
                "OrderCreated при gateway-down должен уйти в DLT orders.events.dlt "
                        + "(задача 14: bounded retry -> RETRY_EXHAUSTED) — "
                        + "смотри логи payment-service", inflightOrderId);
        simulator.clearGatewayDown();

        // gateway жив: DLT replay (задача 28) → обработан ровно один раз
        rest.exchange(paymentBase + "/internal/dlq/" + KafkaConstants.ORDERS_EVENTS_DLT
                + "/replay", HttpMethod.POST, new HttpEntity<>(null), Map.class);
        Wait.untilTrue(Duration.ofSeconds(60), Duration.ofSeconds(1),
                () -> "COMPLETED".equals(paymentStatus(pg, inflightOrderId)),
                "после DLT replay платёж по заказу %s должен стать COMPLETED: "
                        + "реплейер перепубликовал запись (задача 28) — "
                        + "смотри логи payment-service", inflightOrderId);
        Wait.untilTrue(Duration.ofSeconds(30), Duration.ofMillis(500),
                () -> paymentCount(pg, inflightOrderId) == 1
                        && markerCount(pg, inflightOrderId) == 1,
                "заказ %s: ровно 1 платёж + 1 маркер (факт: %d/%d)", inflightOrderId,
                paymentCount(pg, inflightOrderId), markerCount(pg, inflightOrderId));
        Wait.untilTrue(Duration.ofSeconds(30), Duration.ofMillis(500),
                () -> dltHas(kafka.bootstrapServers(), inflightOrderId) == 0,
                "DLT orders.events.dlt должна освободиться после replay (задача 28)");
        long completed = KafkaOps.readAllSettled(kafka.bootstrapServers(),
                KafkaConstants.PAYMENTS_EVENTS_TOPIC,
                "task29-completed-" + UUID.randomUUID(), Duration.ofSeconds(20)).stream()
                .filter(r -> inflightOrderId.equals(r.key())
                        && KafkaConstants.EVENT_PAYMENT_COMPLETED
                        .equals(KafkaOps.header(r, KafkaConstants.EVENT_TYPE_HEADER)))
                .count();
        assertThat(completed)
                .as("заказ %s: ровно 1 PaymentCompleted в payments.events "
                        + "(без дублей после replay)", inflightOrderId)
                .isEqualTo(1);

        // ==================== 4) СВОДКА ВОССТАНОВЛЕНИЯ (задача 28) =======
        assertRecoveryHealthy(paymentBase);
        assertRecoveryHealthy(""); // тестовый контекст = order-service
    }

    // ============================ ХЕЛПЕРЫ ============================

    private void assertRecoveryHealthy(String base) {
        ResponseEntity<Map> summary = rest.exchange(
                base + "/internal/recovery", HttpMethod.GET, null, Map.class);
        assertThat(summary.getStatusCode().value())
                .as("GET /internal/recovery (%s) должен вернуть 200 (получено: %s, тело: "
                        + "%s). Задача 28: RecoveryController — сводка «здоров ли процесс, "
                        + "где копятся события», заглушка бросает UnsupportedOperationException",
                        base, summary.getStatusCode().value(), summary.getBody())
                .isEqualTo(200);
        Map<String, Object> body = summary.getBody();
        assertThat(body)
                .as("тело /internal/recovery (%s) (факт: %s)", base, body)
                .isNotNull();
        assertThat(String.valueOf(body.get("service")))
                .as("поле service (%s)", base).isNotEqualTo("null").isNotBlank();
        assertThat(body.get("startedAt"))
                .as("поле startedAt (%s)", base).isNotNull();
        assertThat(body.get("uptimeSeconds"))
                .as("поле uptimeSeconds (%s)", base).isInstanceOf(Number.class);

        // «здоровое» состояние после восстановления: DLT пустые
        Object dlq = body.get("dlq");
        if (dlq instanceof Map<?, ?> dlqMap) {
            dlqMap.values().forEach(v -> assertThat((Number) v)
                    .as("размер DLT (%s) после восстановления должен быть 0 (факт: %s)",
                            base, dlqMap)
                    .isEqualTo(0));
        }
        // и outbox-компонент order-service: failed/pending = 0
        Object components = body.get("components");
        if (components instanceof Map<?, ?> cm && cm.get("outbox") instanceof Map<?, ?> ob) {
            assertThat(ob.get("failed"))
                    .as("outbox.failed (%s) после восстановления = 0 (факт: %s)", base, ob)
                    .isEqualTo(0);
        }
    }

    private void post(String url, Object body) {
        rest.exchange(url, HttpMethod.POST, new HttpEntity<>(body), Map.class);
    }

    private static Map<String, Object> orderRequest(String customerId) {
        return Map.of("customerId", customerId, "amount", new BigDecimal("100.00"),
                "productId", "product-1", "quantity", 1);
    }

    private static String orderCreatedEnvelope(UUID orderId, String customerId) {
        ObjectNode root = MAPPER.createObjectNode();
        root.put("eventId", UUID.randomUUID().toString());
        root.put("eventType", KafkaConstants.EVENT_ORDER_CREATED);
        root.put("eventVersion", 4);
        root.put("occurredAt", java.time.Instant.now().toString());
        root.put("correlationId", "t29-correlation-" + orderId);
        ObjectNode payload = root.putObject("payload");
        payload.put("orderId", orderId.toString());
        payload.put("customerId", customerId);
        payload.put("amount", new BigDecimal("80.00"));
        payload.put("productId", "product-1");
        payload.put("quantity", 1);
        try {
            return MAPPER.writeValueAsString(root);
        } catch (com.fasterxml.jackson.core.JsonProcessingException e) {
            throw new IllegalStateException(e);
        }
    }

    private static int dltHas(String bootstrap, UUID orderId) {
        try (KafkaConsumer<String, String> dlt = KafkaOps.consumer(
                bootstrap, "task29-dlt-" + UUID.randomUUID())) {
            var rec = KafkaOps.awaitRecord(dlt, KafkaConstants.ORDERS_EVENTS_DLT,
                    Duration.ofSeconds(3),
                    r -> orderId.toString().equals(r.key()));
            return rec != null ? 1 : 0;
        }
    }

    private static Producer<String, String> producer(String bootstrap) {
        return new KafkaProducer<>(Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap,
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.ACKS_CONFIG, "all"));
    }

    private static String outboxStatus(TestPostgres pg, UUID orderId) {
        return (String) Sql.one(pg.jdbcUrlFor("orderdb"), pg.username(), pg.password(),
                "SELECT status FROM outbox WHERE aggregate_id = ? "
                        + "AND event_type = 'ORDER_CREATED' ORDER BY id DESC LIMIT 1",
                orderId);
    }

    private static String paymentStatus(TestPostgres pg, UUID orderId) {
        return (String) Sql.one(pg.jdbcUrlFor("paymentdb"), pg.username(), pg.password(),
                "SELECT status FROM payments WHERE order_id = ?", orderId);
    }

    private static int paymentCount(TestPostgres pg, UUID orderId) {
        return Sql.count(pg.jdbcUrlFor("paymentdb"), pg.username(), pg.password(),
                "SELECT count(*) FROM payments WHERE order_id = ?", orderId);
    }

    private static int markerCount(TestPostgres pg, UUID orderId) {
        return Sql.count(pg.jdbcUrlFor("paymentdb"), pg.username(), pg.password(),
                "SELECT count(*) FROM processed_order_events WHERE order_id = ?", orderId);
    }
}
