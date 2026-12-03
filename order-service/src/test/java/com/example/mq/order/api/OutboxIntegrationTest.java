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
import org.springframework.kafka.core.KafkaTemplate;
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
import java.util.function.Predicate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Интеграционный тест этапа 7: transactional outbox (Kafka-режим).
 *
 * <p>Стэк (Testcontainers): реальные PostgreSQL (orderdb + paymentdb),
 * реальный Kafka и реальный payment-service в той же JVM — как в
 * KafkaIntegrationTest/IdempotencyIntegrationTest. Разница с ними:
 * OrderCreated сюда НЕ отправляют напрямую — заказ создаётся через REST
 * {@code POST /api/orders}, и событие доходит до Kafka только через outbox:
 * <pre>
 *   REST -> OrderService.createOrder (@Transactional)
 *          -> INSERT orders + INSERT outbox (одна транзакция!)
 *   OutboxRelay ( scheduled, poll-interval=300ms в тесте)
 *          -> read PENDING -> publish in Kafka (acks=all) -> mark PROCESSED
 * </pre>
 *
 * <p>Сценарии (требования этапа 7):
 * <ol>
 *   <li>Order + запись outbox — в одной транзакции: заказ виден сразу,
 *       outbox-запись с правильным payload появляется вместе с ним; сбой
 *       «после сохранения заказа, до outbox» откатывает ОБА (двойной
 *       разъезд БД/событие невозможен);</li>
 *   <li>relay публикует OrderCreated из outbox в orders.events (key =
 *       orderId) — без прямой публикации из бизнес-транзакции;</li>
 *   <li>успешная публикация (broker ack) -> запись помечается PROCESSED
 *       (processed_at, retry_count=0);</li>
 *   <li>Kafka недоступен: событие НЕ теряется — запись остаётся PENDING,
 *       retry_count растёт с backoff, заказ в БД на месте; после
 *       восстановления брокера relay публикует событие, заказ доходит
 *       до PAID;</li>
 *   <li>relay остановлен («краш между outbox-save и публикацией»): событие
 *       копится в outbox (PENDING, retry_count=0), после resume
 *       публикуется — без потерь;</li>
 *   <li>сбой «после публикации, до пометки PROCESSED»: событие
 *       републикуется (at-least-once: 2 записи в топике), consumer
 *       (payment-service) дубль гасит по маркеру eventId (этап 6):
 *       один Payment, один маркер, один PaymentCompleted, DLT пусто.</li>
 * </ol>
 *
 * <p>Без Docker-демона тесты класса пропускаются автоматически.
 */
@EnabledIf("com.example.mq.order.test.DockerCondition#isDockerAvailable")
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class OutboxIntegrationTest {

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
                            // быстрый in-memory retry: 200ms, 400ms (вместо 1s, 2s, 4s)
                            "--app.mq.retry.backoff-base=200ms",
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
        // быстрый relay (тест не ждёт дефолтных 500ms + 1s backoff):
        registry.add("app.outbox.poll-interval", () -> "300ms");
        registry.add("app.outbox.backoff-base", () -> "200ms");
        // kafka-down сценарий: много попыток, чтобы запись не успела
        // стать FAILED, пока брокер «лежит»
        registry.add("app.outbox.max-retries", () -> "10");
    }

    private static String jdbcUrl(String db) {
        return "jdbc:postgresql://" + PG.getHost() + ":" + PG.getMappedPort(5432) + "/" + db;
    }

    @Autowired
    private TestRestTemplate rest;

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    private JdbcTemplate jdbc; // orderdb (таблица outbox)

    // ============================ ТЕСТЫ ============================

    /**
     * 1) Атомарность: Order и запись outbox закоммичиваются вместе.
     *    REST 201 -> и заказ, и outbox-запись на месте (payload = событие
     *    с eventId); сбой «после сохранения заказа, до outbox» -> откат:
     *    ни заказа, ни outbox-записи.
     */
    @Test
    void createOrder_savesOrderAndOutboxRowAtomically() throws Exception {
        String customerId = "outbox-atomic-" + UUID.randomUUID();
        ResponseEntity<Map> created = postOrder(customerId, "100.00");
        assertThat(created.getStatusCode().value()).isEqualTo(201);
        String orderId = created.getBody().get("id").toString();

        // заказ закоммичен И outbox-запись закоммичена (одна транзакция)
        Map<String, Object> row = outboxRow(orderId, "ORDER_CREATED");
        assertThat(row).as("outbox-запись OrderCreated вместе с заказом").isNotNull();
        assertThat(String.valueOf(row.get("status"))).isIn("PENDING", "PROCESSED");
        String payload = String.valueOf(row.get("payload"));
        assertThat(payload)
                .contains(orderId)
                .contains(customerId)
                .contains("\"eventId\""); // idempotency key для consumer'а

        // сбой «после сохранения заказа, до outbox» (one-shot):
        // REST 500, транзакция откатилась — ни заказа, ни outbox-записи
        String customerId2 = "outbox-atomic-fault-" + UUID.randomUUID();
        arm("/internal/outbox/fault/after-order-save");
        try {
            ResponseEntity<Map> failed = postOrder(customerId2, "50.00");
            assertThat(failed.getStatusCode().value()).as("сбой уходит наверх (500)").isGreaterThanOrEqualTo(500);
            Thread.sleep(300); // даём relay «уточнить» мир (он тут ни при чём)
            assertThat(orderCountByCustomer(customerId2)).as("заказ НЕ закоммичен").isZero();
            assertThat(outboxCountByCustomer(customerId2)).as("outbox-запись НЕ появилась").isZero();
        } finally {
            disarm("/internal/outbox/fault/after-order-save");
        }
    }

    /**
     * 2) Relay публикует OrderCreated из outbox в orders.events (key =
     *    orderId). Бизнес-транзакция в брокер не ходит: запись появляется
     *    в топике только после работы relay (~300ms после REST 201).
     */
    @Test
    void relay_publishesOrderCreatedToKafka() {
        String orderId = createOrder("outbox-relay", "100.00");

        await().atMost(30, TimeUnit.SECONDS).pollInterval(300, TimeUnit.MILLISECONDS)
                .until(() -> countRecords(KafkaConstants.ORDERS_EVENTS_TOPIC, orderId) == 1);

        // событие дошло до consumer'а и оплачено: путь через outbox живой
        await().atMost(30, TimeUnit.SECONDS).pollInterval(300, TimeUnit.MILLISECONDS)
                .until(() -> "COMPLETED".equals(paymentStatus(orderId)));
    }

    /**
     * 3) Успешная публикация (broker ack, acks=all) -> запись outbox
     *    помечается PROCESSED: processed_at заполнен, retry_count=0.
     */
    @Test
    void outboxEntry_markedProcessedAfterKafkaAck() {
        String orderId = createOrder("outbox-processed", "100.00");

        await().atMost(30, TimeUnit.SECONDS).pollInterval(300, TimeUnit.MILLISECONDS)
                .until(() -> "PAID".equals(orderStatus(orderId)));
        await().atMost(10, TimeUnit.SECONDS).pollInterval(200, TimeUnit.MILLISECONDS)
                .until(() -> "PROCESSED".equals(outboxStatus(orderId, "ORDER_CREATED")));

        Map<String, Object> row = outboxRow(orderId, "ORDER_CREATED");
        assertThat(row.get("processed_at")).as("processed_at заполнен relay'ем").isNotNull();
        assertThat(((Number) row.get("retry_count")).intValue()).as("без повторов").isZero();
    }

    /**
     * 4) Kafka недоступен: событие НЕ теряется.
     *    a) REST 201 (бизнес-транзакция брокеру не нужна) — заказ и
     *       outbox-запись закоммичены;
     *    b) relay не может опубликовать: retry_count растёт (backoff),
     *       запись остаётся PENDING (не FAILED — max-retries=10);
     *    c) брокер восстановлен -> relay публикует -> заказ PAID,
     *       запись PROCESSED, событие в топике ровно одно.
     */
    @Test
    void kafkaDown_eventNotLost_republishedAfterRecovery() {
        final String orderId;
        KAFKA.stop();
        try {
            orderId = createOrder("outbox-kafka-down", "100.00");

            // заказ и outbox-запись закоммичены, брокеру не нужны
            Map<String, Object> row = outboxRow(orderId, "ORDER_CREATED");
            assertThat(row).isNotNull();
            assertThat(orderStatus(orderId)).isEqualTo("CREATED");
            assertThat(paymentCount(orderId)).as("платёж пока не создаётся").isZero();

            // relay пробует публиковать и не может: retry_count растёт
            await().atMost(60, TimeUnit.SECONDS).pollInterval(1, TimeUnit.SECONDS)
                    .until(() -> outboxRetryCount(orderId, "ORDER_CREATED") >= 1);
            assertThat(outboxStatus(orderId, "ORDER_CREATED"))
                    .as("ещё PENDING, не FAILED (max-retries=10)").isEqualTo("PENDING");
        } finally {
            KAFKA.start();
        }

        // восстановление: relay публикует накопленное событие,
        // consumer обрабатывает, заказ доходит до PAID
        await().atMost(90, TimeUnit.SECONDS).pollInterval(500, TimeUnit.MILLISECONDS)
                .until(() -> "PAID".equals(orderStatus(orderId)));
        await().atMost(30, TimeUnit.SECONDS).pollInterval(300, TimeUnit.MILLISECONDS)
                .until(() -> "PROCESSED".equals(outboxStatus(orderId, "ORDER_CREATED")));
        assertThat(countRecords(KafkaConstants.ORDERS_EVENTS_TOPIC, orderId))
                .as("событие доставлено (ровно один раз, дублей нет)").isEqualTo(1);
    }

    /**
     * 5) «Крах между outbox-save и публикацией»: relay остановлен.
     *    Событие копится в outbox (PENDING, retry_count=0 — relay даже
     *    не пробовал), в топик не попало, платёж не создаётся. После
     *    resume — публикуется, заказ PAID, запись PROCESSED. Без потерь.
     */
    @Test
    void relayPaused_eventAccumulatesInTable_publishedAfterResume() throws Exception {
        final String orderId;
        arm("/internal/outbox/relay/pause");
        try {
            orderId = createOrder("outbox-relay-paused", "100.00");
            Thread.sleep(2500); // несколько «пропущенных» итераций relay (300ms)

            assertThat(countRecords(KafkaConstants.ORDERS_EVENTS_TOPIC, orderId))
                    .as("relay не ходит в брокер — события в топике нет").isZero();
            assertThat(outboxStatus(orderId, "ORDER_CREATED")).isEqualTo("PENDING");
            assertThat(outboxRetryCount(orderId, "ORDER_CREATED")).isZero();
            assertThat(orderStatus(orderId)).isEqualTo("CREATED");
        } finally {
            disarm("/internal/outbox/relay/pause");
        }

        // resume: накопленное событие опубликовано
        await().atMost(30, TimeUnit.SECONDS).pollInterval(300, TimeUnit.MILLISECONDS)
                .until(() -> "PAID".equals(orderStatus(orderId)));
        await().atMost(10, TimeUnit.SECONDS).pollInterval(200, TimeUnit.MILLISECONDS)
                .until(() -> "PROCESSED".equals(outboxStatus(orderId, "ORDER_CREATED")));
        assertThat(countRecords(KafkaConstants.ORDERS_EVENTS_TOPIC, orderId)).isEqualTo(1);
    }

    /**
     * 6) «Крах после публикации, до пометки PROCESSED»: relay опубликовал
     *    событие (broker ack), но пометка не закоммичена. Запись остаётся
     *    PENDING -> relay публикует событие ВТОРОЙ раз (at-least-once:
     *    2 записи с тем же eventId в топике). Consumer (payment-service)
     *    дубль гасит по маркеру eventId (этап 6): один Payment, один
     *    маркер, один PaymentCompleted, заказ PAID, DLT пусто.
     */
    @Test
    void crashAfterPublish_beforeMarked_republishes_consumerSkipsDuplicate() throws Exception {
        arm("/internal/outbox/fault/after-publish");
        try {
            String orderId = createOrder("outbox-republish", "100.00");

            // 1-й проход relay: публикация + «краш» (без пометки);
            // 2-й проход: републикация + PROCESSED
            await().atMost(30, TimeUnit.SECONDS).pollInterval(300, TimeUnit.MILLISECONDS)
                    .until(() -> "PROCESSED".equals(outboxStatus(orderId, "ORDER_CREATED")));

            // at-least-once стал видимым: событие в топике ДВАЖДЫ
            // (одинаковый eventId — consumer идемпотентен, этап 6)
            assertThat(countRecords(KafkaConstants.ORDERS_EVENTS_TOPIC, orderId))
                    .as("репликация: 2 записи в топике (at-least-once)").isEqualTo(2);

            // consumer дубль не переработал
            assertThat(paymentCount(orderId)).as("ровно один Payment").isEqualTo(1);
            assertThat(paymentMarkerCount(orderId)).as("ровно один маркер eventId").isEqualTo(1);
            assertThat(countRecords(KafkaConstants.PAYMENTS_EVENTS_TOPIC, orderId))
                    .as("ровно один PaymentCompleted").isEqualTo(1);
            assertThat(orderStatus(orderId)).isEqualTo("PAID");
            Thread.sleep(1000); // даём «лишним» обработкам дойти до DLT, если бы были
            assertThat(countRecords(KafkaConstants.ORDERS_EVENTS_DLT, orderId)).isZero();
        } finally {
            disarm("/internal/outbox/fault/after-publish");
        }
    }

    // ============================ ХЕЛПЕРЫ: REST ============================

    private ResponseEntity<Map> postOrder(String customerId, String amount) {
        Map<String, Object> payload = new HashMap<>();
        payload.put("customerId", customerId);
        payload.put("amount", new BigDecimal(amount));
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        return rest.exchange("/api/orders", HttpMethod.POST, new HttpEntity<>(payload, headers), Map.class);
    }

    private String createOrder(String customerId, String amount) {
        ResponseEntity<Map> created = postOrder(customerId + "-" + UUID.randomUUID(), amount);
        assertThat(created.getStatusCode().value()).isEqualTo(201);
        return created.getBody().get("id").toString();
    }

    private String orderStatus(String orderId) {
        return rest.getForEntity("/api/orders/" + orderId, Map.class)
                .getBody().get("status").toString();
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

    private String paymentStatus(String orderId) {
        Object status = queryPaymentDb("SELECT status FROM payments WHERE order_id = ?", orderId);
        return status == null ? null : status.toString();
    }

    private int paymentCount(String orderId) {
        return ((Number) queryPaymentDb(
                "SELECT count(*) FROM payments WHERE order_id = ?", orderId)).intValue();
    }

    private int paymentMarkerCount(String orderId) {
        return ((Number) queryPaymentDb(
                "SELECT count(*) FROM processed_order_events WHERE order_id = ?", orderId)).intValue();
    }

    // ============================ ХЕЛПЕРЫ: Kafka ============================

    /** Количество записей с данным key (и фильтром по value) в топике. */
    private int countRecords(String topic, String key) {
        return countRecords(topic, key, v -> true);
    }

    private int countRecords(String topic, String key, Predicate<String> valueFilter) {
        long total = endOffset(topic);
        int count = 0;
        long deadline = System.currentTimeMillis() + 15_000;
        try (KafkaConsumer<String, String> consumer =
                     rawConsumer(topic, "it-outbox-" + UUID.randomUUID())) {
            long seen = 0;
            while (seen < total && System.currentTimeMillis() < deadline) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
                for (ConsumerRecord<String, String> r : records) {
                    if (key.equals(r.key()) && valueFilter.test(r.value())) {
                        count++;
                    }
                }
                seen += records.count();
            }
        }
        return count;
    }

    /** Сумма end-offset'ов всех партиций топика (0, если топика нет). */
    private long endOffset(String topic) {
        try (Admin admin = Admin.create(Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers()))) {
            Set<String> topics = admin.listTopics().names().get(10, TimeUnit.SECONDS);
            if (!topics.contains(topic)) {
                return 0;
            }
            List<TopicPartition> partitions = admin.describeTopics(List.of(topic))
                    .topicNameValues().get(topic).get(10, TimeUnit.SECONDS)
                    .partitions().stream()
                    .map(info -> new TopicPartition(topic, info.partition()))
                    .toList();
            Map<TopicPartition, OffsetSpec> specs = new HashMap<>();
            for (TopicPartition tp : partitions) {
                specs.put(tp, OffsetSpec.latest());
            }
            Map<TopicPartition, org.apache.kafka.clients.admin.ListOffsetsResult.ListOffsetsResultInfo> end =
                    admin.listOffsets(specs).all().get(10, TimeUnit.SECONDS);
            return end.values().stream()
                    .mapToLong(org.apache.kafka.clients.admin.ListOffsetsResult.ListOffsetsResultInfo::offset)
                    .sum();
        } catch (Exception e) {
            throw new AssertionError("Cannot read end offsets of topic " + topic, e);
        }
    }

    private KafkaConsumer<String, String> rawConsumer(String topic, String group) {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, group);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);
        consumer.subscribe(List.of(topic));
        return consumer;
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
