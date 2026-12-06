package com.example.mq.order.api;

import com.example.mq.common.KafkaConstants;
import com.example.mq.payment.PaymentApplication;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIf;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.containers.PostgreSQLContainer;

import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * E2E-тест этапа 8F (recovery) order-service: outbox как «место, где живёт
 * событие» и replay необработанных записей (Kafka + PostgreSQL,
 * Testcontainers; payment-service в той же JVM — consumer событий).
 *
 * <p>Сценарии (требования этапа 8F):
 * <ol>
 *   <li><b>Сбой Kafka — outbox-события не теряются.</b> Брокер мёртв:
 *       заказ создаётся (бизнес-транзакция брокеру не нужна), outbox-запись
 *       переживает max-retries и становится FAILED — но ЦЕЛИКА (payload с
 *       eventId на месте). Сводка восстановления (/internal/recovery,
 *       /internal/outbox/status) показывает failed&gt;0. После восстановления
 *       брокера операторский replay (includeFailed=true) публикует запись —
 *       заказ доходит до PAID, событие в топике ровно одно;</li>
 *   <li><b>Повторный replay — no дублей.</b> Повторный вызов replay после
 *       успеха: PROCESSED-записи пропущены, новых публикаций нет — ровно
 *       один платёж, один маркер, один PaymentCompleted (eventId не
 *       меняется, consumer'ы идемпотентны, этапы 6/8B);</li>
 *   <li><b>Replay PENDING-записи по id.</b> Relay «лежит» (пауза —
 *       как упавший процесс), запись PENDING; оператор видит её в
 *       /internal/outbox/records и вызывает точечный replay [id] —
 *       публикация без работы relay (backoff не ждётся);</li>
 *   <li><b>Сбой PostgreSQL — атомарность сохраняется.</b> БД мёртва:
 *       POST /api/orders -> 5xx, в БД НИЧЕГО не закоммичилось (ни заказа,
 *       ни outbox-записи — «фантомного события без заказа» нет); после
 *       восстановления БД новые заказы работают штатно (PAID);</li>
 *   <li><b>Сводка восстановления</b> в Kafka-режиме: /internal/recovery
 *       содержит процесс + DLT-размеры + компонент outbox; recovery-
 *       метрики видны в actuator'е.</li>
 * </ol>
 *
 * <p>Без Docker-демона класс пропускается (DockerCondition).
 */
@EnabledIf("com.example.mq.order.test.DockerCondition#isDockerAvailable")
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class OutboxReplayIntegrationTest {

    static final PostgreSQLContainer<?> PG = new PostgreSQLContainer<>("postgres:16-alpine")
            .withDatabaseName("orderdb")
            .withInitScript("test-postgres-init.sql"); // создаст и paymentdb

    static final KafkaContainer KAFKA = new KafkaContainer(
            org.testcontainers.utility.DockerImageName.parse("apache/kafka:3.7.0"));

    static ConfigurableApplicationContext paymentApp;
    static String paymentBaseUrl;

    static {
        if (DockerClientFactory.instance().isDockerAvailable()) {
            PG.start();
            KAFKA.start();

            paymentApp = new SpringApplicationBuilder(PaymentApplication.class)
                    .web(WebApplicationType.SERVLET)
                    .run(kafkaArgs(
                            "--server.port=0",
                            "--spring.datasource.url=" + jdbcUrl("paymentdb"),
                            "--spring.datasource.username=" + PG.getUsername(),
                            "--spring.datasource.password=" + PG.getPassword(),
                            "--spring.flyway.locations=classpath:db/migration/payment",
                            "--app.mq.retry.backoff-base=100ms",
                            "--app.mq.retry.max-retries=2",
                            "--logging.level.root=WARN"));

            paymentBaseUrl = "http://localhost:"
                    + paymentApp.getEnvironment().getProperty("local.server.port", Integer.class);
        }
    }

    private static String[] kafkaArgs(String... extra) {
        List<String> all = new ArrayList<>(List.of(
                "--app.rabbitmq.enabled=false",
                "--app.kafka.enabled=true",
                "--spring.kafka.bootstrap-servers=" + KAFKA.getBootstrapServers()));
        all.addAll(List.of(extra));
        return all.toArray(new String[0]);
    }

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", PG::getJdbcUrl);
        registry.add("spring.datasource.username", PG::getUsername);
        registry.add("spring.datasource.password", PG::getPassword);
        registry.add("app.rabbitmq.enabled", () -> "false");
        registry.add("app.kafka.enabled", () -> "true");
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
        // быстрый relay + быстрый backoff: FAILED наступает за ~1s (тест не ждёт)
        registry.add("app.outbox.poll-interval", () -> "150ms");
        registry.add("app.outbox.backoff-base", () -> "100ms");
        registry.add("app.outbox.max-retries", () -> "3");
    }

    private static String jdbcUrl(String db) {
        return "jdbc:postgresql://" + PG.getHost() + ":" + PG.getMappedPort(5432) + "/" + db;
    }

    @Autowired
    private TestRestTemplate rest;

    @Autowired
    private JdbcTemplate jdbc; // orderdb

    // ============================ ТЕСТЫ ============================

    /**
     * 8F.1) Сбой Kafka: outbox-событие НЕ теряется. Запись становится
     * FAILED (max-retries=3, backoff ~100/200/400ms) — но payload с
     * eventId цел; сводка восстановления видит failed&gt;0. Брокер
     * восстановлен -> replay (includeFailed=true) -> событие опубликовано,
     * заказ PAID, запись PROCESSED, в топике ровно одна запись.
     */
    @Test
    void kafkaDown_outboxNotLost_replayAfterRecovery_publishes() throws Exception {
        final String orderId;
        KAFKA.stop();
        try {
            orderId = createOrder("8f-kafka-down", "100.00");

            // бизнес-часть на месте: заказ закоммичен, брокер не нужен
            assertThat(orderStatus(orderId)).isEqualTo("CREATED");
            assertThat(paymentCount(orderId)).isZero();

            // relay не может опубликовать: запись доходит до FAILED,
            // но НЕ теряет payload (событие «живёт» в outbox)
            await().atMost(30, TimeUnit.SECONDS).pollInterval(300, TimeUnit.MILLISECONDS)
                    .until(() -> "FAILED".equals(outboxStatus(orderId, "ORDER_CREATED")));
            String payload = outboxPayload(orderId, "ORDER_CREATED");
            assertThat(payload).contains(orderId).contains("\"eventId\"");

            // сводка восстановления: оператор видит, что накопилось
            Map<String, Object> summary = get("/internal/recovery");
            @SuppressWarnings("unchecked")
            Map<String, Object> components = (Map<String, Object>) summary.get("components");
            @SuppressWarnings("unchecked")
            Map<String, Object> outboxView = (Map<String, Object>) components.get("outbox");
            assertThat(((Number) outboxView.get("failed")).intValue())
                    .as("outbox-компонент сводки: failed >= 1")
                    .isGreaterThanOrEqualTo(1);

            Map<String, Object> status = get("/internal/outbox/status");
            assertThat(((Number) status.get("failed")).intValue()).isGreaterThanOrEqualTo(1);
        } finally {
            KAFKA.start();
        }

        // операторский replay: FAILED-записи — только с includeFailed=true
        Map<String, Object> result = post("/internal/outbox/replay",
                Map.of("includeFailed", true));
        assertThat(((Number) result.get("republished")).intValue()).isGreaterThanOrEqualTo(1);

        // событие доставлено, бизнес-эффект один
        await().atMost(60, TimeUnit.SECONDS).pollInterval(500, TimeUnit.MILLISECONDS)
                .until(() -> "PAID".equals(orderStatus(orderId)));
        await().atMost(20, TimeUnit.SECONDS).pollInterval(300, TimeUnit.MILLISECONDS)
                .until(() -> "PROCESSED".equals(outboxStatus(orderId, "ORDER_CREATED")));
        assertExactlyOnce(orderId);
    }

    /**
     * 8F.2) Повторный replay — IDEMPOTENT: после успеха необработанных
     * записей нет (requested=0), новых публикаций нет, бизнес-состояние
     * не изменилось (ровно один платёж/маркер/PaymentCompleted).
     */
    @Test
    void repeatReplay_isIdempotent_noDuplicates() throws Exception {
        final String orderId;
        KAFKA.stop();
        try {
            orderId = createOrder("8f-repeat", "100.00");
            await().atMost(30, TimeUnit.SECONDS).pollInterval(300, TimeUnit.MILLISECONDS)
                    .until(() -> "FAILED".equals(outboxStatus(orderId, "ORDER_CREATED")));
        } finally {
            KAFKA.start();
        }

        Map<String, Object> first = post("/internal/outbox/replay",
                Map.of("includeFailed", true));
        assertThat(((Number) first.get("republished")).intValue()).isGreaterThanOrEqualTo(1);
        await().atMost(60, TimeUnit.SECONDS).pollInterval(500, TimeUnit.MILLISECONDS)
                .until(() -> "PAID".equals(orderStatus(orderId)));

        // повторный replay (тот же вызов, что и первый):
        // PROCESSED-записи не reпубликуются — requested=0, republished=0
        Map<String, Object> second = post("/internal/outbox/replay",
                Map.of("includeFailed", true));
        assertThat(((Number) second.get("requested")).intValue())
                .as("необработанных записей больше нет").isZero();
        assertThat(((Number) second.get("republished")).intValue()).isZero();

        // бизнес-состояние не изменилось: ровно один раз
        Thread.sleep(2000); // дублям (если бы были) дойти до DLT/топика
        assertExactlyOnce(orderId);
    }

    /**
     * 8F.3) PENDING-запись (relay «лежит» — пауза, как упавший процесс):
     * replay по id публикует СЕЙЧАС. Оператор сначала видит запись в
     * /internal/outbox/records, потом вызывает точечный replay [id] —
     * без ожидания backoff и без работы relay.
     */
    @Test
    void pendingRecord_replayById_bypassesBackoff() throws Exception {
        final String orderId;
        // relay «упал» (пауза): запись создаётся, но публикация не происходит
        arm("/internal/outbox/relay/pause");
        KAFKA.stop();
        try {
            orderId = createOrder("8f-pending", "100.00");

            // запись PENDING, relay даже не пытался (retry_count=0)
            assertThat(outboxStatus(orderId, "ORDER_CREATED")).isEqualTo("PENDING");
            assertThat(outboxRetryCount(orderId, "ORDER_CREATED")).isZero();
            assertThat(countRecords(KafkaConstants.ORDERS_EVENTS_TOPIC, orderId))
                    .as("события в топике нет (relay не работает)").isZero();

            // инспекция: запись видна в /internal/outbox/records
            ResponseEntity<List> records =
                    rest.getForEntity("/internal/outbox/records", List.class);
            assertThat(records.getStatusCode().value()).isEqualTo(200);
            Long recordId = null;
            for (Object o : records.getBody()) {
                @SuppressWarnings("unchecked")
                Map<String, Object> view = (Map<String, Object>) o;
                if (orderId.equals(String.valueOf(view.get("aggregateId")))) {
                    recordId = ((Number) view.get("id")).longValue();
                }
            }
            assertThat(recordId).as("PENDING-запись видна в /internal/outbox/records").isNotNull();

            // брокер восстановлен: точечный replay по id
            KAFKA.start();

            Map<String, Object> result = post("/internal/outbox/replay",
                    Map.of("ids", List.of(recordId)));
            assertThat(((Number) result.get("republished")).intValue())
                    .as("replay по id опубликовал запись").isEqualTo(1);
        } finally {
            KAFKA.start(); // idempotent (Testcontainers игнорирует повторный start)
            disarm("/internal/outbox/relay/pause");
        }

        await().atMost(60, TimeUnit.SECONDS).pollInterval(500, TimeUnit.MILLISECONDS)
                .until(() -> "PAID".equals(orderStatus(orderId)));
        assertExactlyOnce(orderId);
    }

    /**
     * 8F.4) Сбой PostgreSQL: POST /api/orders падает (5xx), и в БД ничего
     * не закоммичилось — атомарность транзакции (заказ + outbox):
     * «фантомного события без заказа» нет. После восстановления БД
     * новые заказы работают штатно (PAID) — relay тоже ожил.
     */
    @Test
    void postgresDown_noPhantomRows_newOrderWorksAfterRecovery() throws Exception {
        String customer = "8f-pg-down-" + UUID.randomUUID();
        PG.stop();
        try {
            Thread.sleep(1500); // даём пулу понять, что БД ушла
            ResponseEntity<Map> failed = postOrder(customer, "100.00");
            assertThat(failed.getStatusCode().value())
                    .as("создание заказа при мёртвой БД -> 5xx")
                    .isGreaterThanOrEqualTo(500);
        } finally {
            PG.start();
        }
        Thread.sleep(2000); // пул order-service переподключается

        // НИЧЕГО не закоммичилось: ни заказа, ни outbox-записи
        assertThat(orderCountByCustomer(customer)).as("заказ не закоммичен").isZero();
        assertThat(outboxCountByCustomer(customer))
                .as("outbox-записи нет (нет фантомного события)").isZero();

        // после восстановления: новый заказ проходит штатно
        String orderId = createOrder("8f-pg-recovered", "100.00");
        await().atMost(90, TimeUnit.SECONDS).pollInterval(500, TimeUnit.MILLISECONDS)
                .until(() -> "PAID".equals(orderStatus(orderId)));
        assertExactlyOnce(orderId);
    }

    /**
     * 8F.5) Сводка восстановления в «здоровом» состоянии: /internal/recovery
     * содержит процесс (service/startedAt/uptimeSeconds), DLT-размеры
     * (у order-service — payments.events.dlt + inventory.events.dlt) и
     * компонент outbox (pending=0, failed=0); recovery-метрики в
     * actuator'е (mq.recovery.uptime.seconds).
     */
    @Test
    void recoverySummary_healthyState_andMetricsExposed() {
        Map<String, Object> summary = get("/internal/recovery");
        assertThat(summary.get("service")).isEqualTo("order-service");
        assertThat(summary.get("startedAt")).isInstanceOf(String.class);
        assertThat((Long) summary.get("uptimeSeconds")).isGreaterThanOrEqualTo(0L);

        @SuppressWarnings("unchecked")
        Map<String, Object> dlq = (Map<String, Object>) summary.get("dlq");
        assertThat(dlq).containsKeys(KafkaConstants.PAYMENTS_EVENTS_DLT,
                KafkaConstants.INVENTORY_EVENTS_DLT);

        @SuppressWarnings("unchecked")
        Map<String, Object> components = (Map<String, Object>) summary.get("components");
        @SuppressWarnings("unchecked")
        Map<String, Object> outbox = (Map<String, Object>) components.get("outbox");
        assertThat(outbox).containsKeys("pending", "failed", "relayPaused",
                "lastPublishAt", "publishFailures", "replay");

        ResponseEntity<Map> uptime =
                rest.getForEntity("/actuator/metrics/mq.recovery.uptime.seconds", Map.class);
        assertThat(uptime.getStatusCode().value()).isEqualTo(200);
    }

    // ============================ ХЕЛПЕРЫ: REST ============================

    private ResponseEntity<Map> postOrder(String customerId, String amount) {
        Map<String, Object> payload = new HashMap<>();
        payload.put("customerId", customerId);
        payload.put("amount", new BigDecimal(amount));
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        return rest.exchange("/api/orders", HttpMethod.POST, new HttpEntity<>(payload, headers),
                Map.class);
    }

    private String createOrder(String prefix, String amount) {
        ResponseEntity<Map> created = postOrder(prefix + "-" + UUID.randomUUID(), amount);
        assertThat(created.getStatusCode().value()).isEqualTo(201);
        return created.getBody().get("id").toString();
    }

    private String orderStatus(String orderId) {
        return rest.getForEntity("/api/orders/" + orderId, Map.class)
                .getBody().get("status").toString();
    }

    private Map<String, Object> get(String path) {
        ResponseEntity<Map> response = rest.getForEntity(path, Map.class);
        assertThat(response.getStatusCode().value()).isEqualTo(200);
        return response.getBody();
    }

    private Map<String, Object> post(String path, Map<String, Object> body) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        ResponseEntity<Map> response =
                rest.exchange(path, HttpMethod.POST, new HttpEntity<>(body, headers), Map.class);
        assertThat(response.getStatusCode().value()).isEqualTo(200);
        return response.getBody();
    }

    private void arm(String path) {
        assertThat(rest.exchange(path, HttpMethod.POST, null, Void.class)
                .getStatusCode().value()).isEqualTo(204);
    }

    private void disarm(String path) {
        rest.exchange(path, HttpMethod.DELETE, null, Void.class);
    }

    // ============================ ХЕЛПЕРЫ: outbox (orderdb) ============================

    private Map<String, Object> outboxRow(String orderId, String eventType) {
        try {
            return jdbc.queryForMap(
                    "SELECT * FROM outbox WHERE aggregate_id = ? AND event_type = ?",
                    UUID.fromString(orderId), eventType);
        } catch (org.springframework.dao.IncorrectResultSizeDataAccessException e) {
            return null;
        }
    }

    private String outboxStatus(String orderId, String eventType) {
        Map<String, Object> row = outboxRow(orderId, eventType);
        return row == null ? null : String.valueOf(row.get("status"));
    }

    private String outboxPayload(String orderId, String eventType) {
        Map<String, Object> row = outboxRow(orderId, eventType);
        return row == null ? null : String.valueOf(row.get("payload"));
    }

    private int outboxRetryCount(String orderId, String eventType) {
        Map<String, Object> row = outboxRow(orderId, eventType);
        return row == null ? -1 : ((Number) row.get("retry_count")).intValue();
    }

    private int orderCountByCustomer(String customerId) {
        Integer c = jdbc.queryForObject(
                "SELECT count(*) FROM orders WHERE customer_id = ?", Integer.class, customerId);
        return c == null ? 0 : c;
    }

    private int outboxCountByCustomer(String customerId) {
        Integer c = jdbc.queryForObject(
                "SELECT count(*) FROM outbox WHERE payload LIKE ?", Integer.class,
                "%" + customerId + "%");
        return c == null ? 0 : c;
    }

    // ============================ ХЕЛПЕРЫ: paymentdb ============================

    private Object queryPaymentDb(String sql, String orderId) {
        try (Connection c = DriverManager.getConnection(jdbcUrl("paymentdb"),
                                                     PG.getUsername(), PG.getPassword());
             PreparedStatement ps = c.prepareStatement(sql)) {
            ps.setObject(1, UUID.fromString(orderId));
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getObject(1);
            }
        } catch (Exception e) {
            throw new AssertionError("Cannot inspect paymentdb", e);
        }
    }

    private int paymentCount(String orderId) {
        return ((Number) queryPaymentDb(
                "SELECT count(*) FROM payments WHERE order_id = ?", orderId)).intValue();
    }

    private int paymentMarkerCount(String orderId) {
        return ((Number) queryPaymentDb(
                "SELECT count(*) FROM processed_order_events WHERE order_id = ?", orderId))
                .intValue();
    }

    /** «Ровно один раз»: 1 платёж COMPLETED, 1 маркер, 1 PaymentCompleted, DLT пусто. */
    private void assertExactlyOnce(String orderId) {
        assertThat(paymentCount(orderId)).as("ровно один платёж").isEqualTo(1);
        assertThat(queryPaymentDb(
                "SELECT status FROM payments WHERE order_id = ?", orderId)).isEqualTo("COMPLETED");
        assertThat(paymentMarkerCount(orderId)).as("ровно один маркер eventId").isEqualTo(1);
        assertThat(countRecords(KafkaConstants.PAYMENTS_EVENTS_TOPIC, orderId,
                KafkaConstants.EVENT_PAYMENT_COMPLETED))
                .as("ровно один PaymentCompleted").isEqualTo(1);
        assertThat(countRecords(KafkaConstants.ORDERS_EVENTS_DLT, orderId))
                .as("в DLT ничего не упало").isZero();
    }

    // ============================ ХЕЛПЕРЫ: Kafka ============================

    /** Записи в топике с данным key (и, опционально, x-event-type). */
    private int countRecords(String topic, String key) {
        return countRecords(topic, key, null, v -> true);
    }

    private int countRecords(String topic, String key, String eventType) {
        return countRecords(topic, key, eventType, v -> true);
    }

    private int countRecords(String topic, String key, String eventType,
                             java.util.function.Predicate<String> valueFilter) {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "it-8f-" + UUID.randomUUID());
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(topic));
            int count = 0;
            int emptyPolls = 0;
            long deadline = System.currentTimeMillis() + 20_000;
            while (System.currentTimeMillis() < deadline && emptyPolls < 3) {
                ConsumerRecords<String, String> recs = consumer.poll(Duration.ofMillis(500));
                if (recs.isEmpty()) {
                    emptyPolls++;
                    continue;
                }
                emptyPolls = 0;
                for (ConsumerRecord<String, String> r : recs) {
                    if (!key.equals(r.key()) || !valueFilter.test(r.value())) {
                        continue;
                    }
                    if (eventType != null && !eventType.equals(header(r,
                            KafkaConstants.EVENT_TYPE_HEADER))) {
                        continue;
                    }
                    count++;
                }
            }
            return count;
        }
    }

    private static String header(ConsumerRecord<String, String> record, String name) {
        org.apache.kafka.common.header.Header h = record.headers().lastHeader(name);
        return h == null ? "" : new String(h.value(), java.nio.charset.StandardCharsets.UTF_8);
    }

    @AfterAll
    static void shutdown() {
        if (paymentApp != null) {
            paymentApp.close();
        }
        if (KAFKA.isRunning()) {
            KAFKA.stop();
        }
        if (PG.isRunning()) {
            PG.stop();
        }
    }
}
