package com.example.mq.tasks;

import com.example.mq.common.KafkaConstants;
import com.example.mq.order.OrderApplication;
import com.example.mq.payment.PaymentApplication;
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
 * Задача 28 Recovery (docs/learning-map.md): восстановление после сбоев —
 * replay DLT и outbox + сводка /internal/recovery.
 *
 * <p>Сценарии (проверки — НАПРЯМУЮ: Kafka/SQL/actuator):
 * <ol>
 *   <li><b>(a)</b> consumer остановлен → события копились → рестарт:
 *       без потерь (все обработаны, по 1 платежу);</li>
 *   <li><b>(b)</b> poison (gateway down → RETRY_EXHAUSTED) → DLT →
 *       POST /internal/dlq/{dlt}/replay → обработан ровно один раз
 *       (1 платёж, 1 маркер, 1 PaymentCompleted); повторный replay —
 *       без дублей (идемпотентность);</li>
 *   <li><b>(c)</b> Kafka мёртва → заказ создаётся (REST 201), событие в
 *       outbox (PENDING/FAILED) → Kafka жива → relay/операторский replay
 *       публикует: ровно 1 OrderCreated, платёж COMPLETED, outbox
 *       PROCESSED;</li>
 *   <li><b>(d)</b> GET /internal/recovery: 200 + service + startedAt +
 *       uptimeSeconds (+ dlq/компоненты) — у обоих сервисов.</li>
 * </ol>
 *
 * <p>Поднято: payment-service (@SpringBootTest, быстрый retry) +
 * order-service (ServiceApps, быстрый outbox), Kafka + Postgres.
 */
@Disabled("Задача 28 Recovery: включите после выполнения (снять @Disabled — см. docs/learning-prompts.md)")
@Tag("task28")
@EnabledIf("com.example.mq.tasks.test.DockerCondition#isDockerAvailable")
@SpringBootTest(classes = PaymentApplication.class,
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class Task28Test {

    private static final ObjectMapper MAPPER = new ObjectMapper()
            .findAndRegisterModules()
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);

    static final ServiceApps APPS = new ServiceApps();
    static ConfigurableApplicationContext ORDER_APP;
    static String orderBase;

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry registry) {
        TestProps.db(registry, TaskContainers.pg("paymentdb", "test-postgres-init.sql"), "paymentdb");
        TestProps.kafka(registry, TaskContainers.kafka());
    }

    @Autowired
    private TestRestTemplate rest; // к payment-service (тестовый контекст)

    @Autowired
    private KafkaListenerEndpointRegistry registry;

    @BeforeAll
    static void startOrder() {
        TestPostgres pg = TaskContainers.pg("paymentdb", "test-postgres-init.sql");
        TestKafkaBroker kafka = TaskContainers.kafka();
        ORDER_APP = APPS.start(OrderApplication.class,
                TestProps.dbAndKafkaArgs(pg, "orderdb", kafka,
                        "--app.outbox.poll-interval=200",
                        "--app.outbox.backoff-base=100ms",
                        "--app.outbox.max-retries=2"));
        orderBase = ServiceApps.baseUrl(ORDER_APP);
    }

    @AfterAll
    static void tearDown() {
        APPS.close();
        TaskContainers.close();
    }

    @Test
    void a_consumerRestart_noLoss() throws Exception {
        TestPostgres pg = TaskContainers.pg("paymentdb", "test-postgres-init.sql");
        TestKafkaBroker kafka = TaskContainers.kafka();
        String bootstrap = kafka.bootstrapServers();

        MessageListenerContainer container = containerForGroup(
                KafkaConstants.PAYMENTS_CONSUMER_GROUP);
        container.stop();
        List<UUID> orderIds = List.of(UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID());
        try (Producer<String, String> producer = producer(bootstrap)) {
            for (UUID orderId : orderIds) {
                KafkaOps.send(producer, KafkaConstants.ORDERS_EVENTS_TOPIC,
                        orderId.toString(), orderCreatedEnvelope(orderId, "t28a-customer"),
                        Map.of(KafkaConstants.EVENT_TYPE_HEADER,
                                KafkaConstants.EVENT_ORDER_CREATED));
            }
        }
        try {
            // consumer мёртв: ничего не обработано
            Thread.sleep(1500);
            for (UUID id : orderIds) {
                assertThat(paymentStatus(pg, id))
                        .as("consumer остановлен — платёж по заказу %s ещё не создан", id)
                        .isNull();
            }
        } finally {
            container.start();
        }
        Wait.untilTrue(Duration.ofSeconds(60), Duration.ofSeconds(1),
                () -> orderIds.stream().allMatch(id ->
                        "COMPLETED".equals(paymentStatus(pg, id))),
                "(a) потери: после рестарта consumer'а все накопленные OrderCreated "
                        + "должны быть обработаны (at-least-once, задачи 12/13) — "
                        + "смотри логи payment-service");
        for (UUID id : orderIds) {
            assertThat(paymentCount(pg, id))
                    .as("(a) ровно 1 платёж по заказу %s", id)
                    .isEqualTo(1);
        }
    }

    @Test
    void b_poisonToDlt_replayProcessesExactlyOnce() {
        TestPostgres pg = TaskContainers.pg("paymentdb", "test-postgres-init.sql");
        TestKafkaBroker kafka = TaskContainers.kafka();
        String bootstrap = kafka.bootstrapServers();
        UUID orderId = UUID.randomUUID();

        // gateway down: OrderCreated → bounded retry → DLT (RETRY_EXHAUSTED)
        rest.postForEntity("/internal/simulator/fail-all", null, Void.class);
        try (Producer<String, String> producer = producer(bootstrap)) {
            KafkaOps.send(producer, KafkaConstants.ORDERS_EVENTS_TOPIC,
                    orderId.toString(), orderCreatedEnvelope(orderId, "t28b-customer"),
                    Map.of(KafkaConstants.EVENT_TYPE_HEADER,
                            KafkaConstants.EVENT_ORDER_CREATED));
        }
        Wait.untilTrue(Duration.ofSeconds(60), Duration.ofSeconds(1),
                () -> dltHas(bootstrap, orderId) >= 1,
                "(b) OrderCreated при gateway-down должен уйти в DLT "
                        + "orders.events.dlt (задача 14: bounded retry -> "
                        + "RETRY_EXHAUSTED) — смотри логи payment-service",
                orderId);
        rest.delete("/internal/simulator/fail-all");

        // replay: перепубликация в исходный топик → обработано ровно один раз
        ResponseEntity<Map> replayed = rest.postForEntity(
                "/internal/dlq/" + KafkaConstants.ORDERS_EVENTS_DLT + "/replay",
                null, Map.class);
        assertThat(replayed.getStatusCode().value())
                .as("(b) POST /internal/dlq/%s/replay должен вернуть 2xx (получено: %s, "
                        + "тело: %s). Задача 28: DlqReplayer — одноразовая consumer-группа, "
                        + "перепубликация записей DLT в исходный топик; бёны реплейера и "
                        + "контроллер — заглушки",
                        KafkaConstants.ORDERS_EVENTS_DLT,
                        replayed.getStatusCode().value(), replayed.getBody())
                .isLessThan(300);
        Wait.untilTrue(Duration.ofSeconds(60), Duration.ofSeconds(1),
                () -> "COMPLETED".equals(paymentStatus(pg, orderId)),
                "(b) после replay платёж по заказу %s должен стать COMPLETED: "
                        + "реплейер перепубликовал запись, consumer обработал — "
                        + "смотри логи payment-service", orderId);
        Wait.untilTrue(Duration.ofSeconds(30), Duration.ofMillis(500),
                () -> markerCount(pg, orderId) == 1,
                "(b) маркер processed_order_events по заказу %s = 1 (факт: %d)",
                orderId, markerCount(pg, orderId));
        // повторный replay — без дублей (идемпотентность по eventId, задача 15)
        rest.postForEntity("/internal/dlq/" + KafkaConstants.ORDERS_EVENTS_DLT + "/replay",
                null, Map.class);
        Wait.untilTrue(Duration.ofSeconds(30), Duration.ofMillis(500),
                () -> paymentCount(pg, orderId) == 1 && markerCount(pg, orderId) == 1,
                "(b) повторный replay не должен создать дублей: 1 платёж + 1 маркер "
                        + "(факт: %d/%d)", orderId, paymentCount(pg, orderId),
                markerCount(pg, orderId));
        assertThat(paymentCount(pg, orderId))
                .as("(b) ровно 1 платёж после двух replay'ев (заказ %s)", orderId)
                .isEqualTo(1);
        long completed = KafkaOps.readAllSettled(bootstrap,
                KafkaConstants.PAYMENTS_EVENTS_TOPIC,
                "task28b-count-" + UUID.randomUUID(), Duration.ofSeconds(20)).stream()
                .filter(r -> orderId.equals(r.key())
                        && KafkaConstants.EVENT_PAYMENT_COMPLETED
                        .equals(KafkaOps.header(r, KafkaConstants.EVENT_TYPE_HEADER)))
                .count();
        assertThat(completed)
                .as("(b) ровно 1 PaymentCompleted в payments.events (заказ %s)", orderId)
                .isEqualTo(1);
    }

    @Test
    void c_kafkaDown_outboxHoldsEvent_relayOrReplayPublishes() {
        TestPostgres pg = TaskContainers.pg("paymentdb", "test-postgres-init.sql");
        TestKafkaBroker kafka = TaskContainers.kafka();
        UUID orderId;
        kafka.stop();
        try {
            // 1) Kafka мёртва: заказ создаётся (бизнес-транзакция не зависит
            //    от брокера), outbox-запись копится
            ResponseEntity<Map> created = rest.exchange(orderBase + "/api/orders",
                    HttpMethod.POST,
                    new HttpEntity<>(orderRequest("t28c-customer"), null), Map.class);
            assertThat(created.getStatusCode().value())
                    .as("(c) Kafka мёртва — POST /api/orders всё равно 201: "
                            + "бизнес-транзакция (заказ + outbox) не зависит от брокера "
                            + "(задача 17: outbox) — факт: %s, тело: %s",
                            created.getStatusCode().value(), created.getBody())
                    .isEqualTo(201);
            orderId = UUID.fromString(String.valueOf(created.getBody().get("id")));
            Wait.untilTrue(Duration.ofSeconds(60), Duration.ofSeconds(1),
                    () -> outboxRowExists(pg, orderId),
                    "(c) outbox-запись по заказу %s должна появиться в orderdb.outbox "
                            + "(PENDING/FAILED): событие «живёт в outbox» до публикации "
                            + "(задача 17) — смотри логи order-service", orderId);
        } finally {
            kafka.startBroker();
        }
        kafka.awaitBrokerUp(Duration.ofSeconds(120));

        // 2) брокер жив: relay (задача 17) или операторский replay
        //    (задача 28: includeFailed) публикует запись
        rest.exchange(orderBase + "/internal/outbox/replay", HttpMethod.POST,
                new HttpEntity<>(Map.of("includeFailed", true)), Map.class);
        Wait.untilTrue(Duration.ofSeconds(90), Duration.ofSeconds(1),
                () -> "PROCESSED".equals(outboxStatus(pg, orderId)),
                "(c) outbox-запись по заказу %s должна стать PROCESSED: relay "
                        + "(задача 17) или операторский replay (задача 28: "
                        + "OutboxReplayer, includeFailed=true) публикует событие — "
                        + "факт: %s", orderId, outboxStatus(pg, orderId));

        // 3) ровно 1 OrderCreated + E2E: платёж COMPLETED
        Wait.untilTrue(Duration.ofSeconds(60), Duration.ofSeconds(1),
                () -> "COMPLETED".equals(paymentStatus(pg, orderId)),
                "(c) платёж по заказу %s должен стать COMPLETED после публикации "
                        + "из outbox (saga: задачи 10/15/17/18)", orderId);
        long createdEvents = KafkaOps.readAllSettled(kafka.bootstrapServers(),
                KafkaConstants.ORDERS_EVENTS_TOPIC,
                "task28c-count-" + UUID.randomUUID(), Duration.ofSeconds(30)).stream()
                .filter(r -> orderId.equals(r.key())
                        && KafkaConstants.EVENT_ORDER_CREATED
                        .equals(KafkaOps.header(r, KafkaConstants.EVENT_TYPE_HEADER)))
                .count();
        assertThat(createdEvents)
                .as("(c) ровно 1 OrderCreated по заказу %s (без дублей "
                        + "relay/replay)", orderId)
                .isEqualTo(1);
    }

    @Test
    void d_recoverySummary_endpointWorks_onBothServices() {
        // payment-service (тестовый контекст)
        ResponseEntity<Map> paymentSummary = rest.getForEntity("/internal/recovery", Map.class);
        assertThat(paymentSummary.getStatusCode().value())
                .as("(d) GET /internal/recovery (payment-service) должен вернуть 200 "
                        + "(получено: %s, тело: %s). Задача 28: RecoveryController — "
                        + "сводка «здоров ли процесс, где копятся события»",
                        paymentSummary.getStatusCode().value(), paymentSummary.getBody())
                .isEqualTo(200);
        Map<String, Object> body = paymentSummary.getBody();
        assertThat(body)
                .as("(d) тело /internal/recovery payment-service (факт: %s)", body)
                .isNotNull();
        assertThat(String.valueOf(body.get("service")))
                .as("(d) поле service").isEqualTo("payment-service");
        assertThat(body.get("startedAt"))
                .as("(d) поле startedAt").isNotNull();
        assertThat(body.get("uptimeSeconds"))
                .as("(d) поле uptimeSeconds (число)")
                .isInstanceOf(Number.class);

        // order-service (ServiceApps)
        ResponseEntity<Map> orderSummary = rest.exchange(orderBase + "/internal/recovery",
                HttpMethod.GET, null, Map.class);
        assertThat(orderSummary.getStatusCode().value())
                .as("(d) GET /internal/recovery (order-service) должен вернуть 200 "
                        + "(получено: %s)", orderSummary.getStatusCode().value())
                .isEqualTo(200);
        Map<String, Object> orderBody = orderSummary.getBody();
        assertThat(orderBody).isNotNull();
        assertThat(orderBody.get("service")).isNotNull();
        assertThat(orderBody.get("uptimeSeconds")).isInstanceOf(Number.class);
        assertThat(orderBody.get("components"))
                .as("(d) order-service: компоненты восстановления (outbox pending/failed)")
                .isNotNull();
    }

    // ============================ ХЕЛПЕРЫ ============================

    private MessageListenerContainer containerForGroup(String groupId) {
        return registry.getListenerContainers().stream()
                .filter(c -> groupId.equals(c.getGroupId()))
                .findFirst()
                .orElseThrow(() -> new AssertionError(
                        "нет listener-контейнера с groupId=" + groupId
                                + " (@KafkaListener на orders.events — задача 12)"));
    }

    /** Есть ли в DLT запись по заказу (poll ~3 с — для Wait.untilTrue). */
    private static int dltHas(String bootstrap, UUID orderId) {
        try (KafkaConsumer<String, String> dlt = KafkaOps.consumer(
                bootstrap, "task28b-dlt-" + UUID.randomUUID())) {
            var rec = KafkaOps.awaitRecord(dlt, KafkaConstants.ORDERS_EVENTS_DLT,
                    Duration.ofSeconds(3),
                    r -> orderId.toString().equals(r.key()));
            return rec != null ? 1 : 0;
        }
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
        root.put("correlationId", "t28-correlation-" + orderId);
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

    private static int markerCount(TestPostgres pg, UUID orderId) {
        return Sql.count(pg.jdbcUrlFor("paymentdb"), pg.username(), pg.password(),
                "SELECT count(*) FROM processed_order_events WHERE order_id = ?", orderId);
    }

    private static boolean outboxRowExists(TestPostgres pg, UUID orderId) {
        return Sql.count(pg.jdbcUrlFor("orderdb"), pg.username(), pg.password(),
                "SELECT count(*) FROM outbox WHERE aggregate_id = ?", orderId) > 0;
    }

    private static String outboxStatus(TestPostgres pg, UUID orderId) {
        return (String) Sql.one(pg.jdbcUrlFor("orderdb"), pg.username(), pg.password(),
                "SELECT status FROM outbox WHERE aggregate_id = ? "
                        + "AND event_type = 'ORDER_CREATED' ORDER BY id DESC LIMIT 1",
                orderId);
    }
}
