package com.example.mq.order.api;

import com.example.mq.common.KafkaConstants;
import com.example.mq.payment.PaymentApplication;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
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
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Интеграционный тест этапа 13: TRANSACTIONAL outbox (Kafka-режим,
 * {@code app.outbox.transactional=true}).
 *
 * <p>События одного агрегата (заказа) relay публикует ОДНОЙ
 * Kafka-транзакцией (transactional producer). Consumer читает с
 * {@code read_committed} и видит: либо все события агрегата (commit),
 * либо ни одного (abort) — частичная видимость исключена.
 *
 * <p>Стэк (Testcontainers): PostgreSQL (orderdb + paymentdb), Kafka,
 * реальный payment-service (проверка, что дубль гасит идемпотентность).
 *
 * <p>Сценарии:
 * <ol>
 *   <li>два события одного заказа (OrderCreated + OrderCancelled) —
 *       одна транзакция: для read_committed consumer'а «появились»
 *       атомарно, в топике по одному;</li>
 *   <li>сбой ВНУТРИ транзакции (mid-transaction): группа abort'ится —
 *       ни одной записи НЕ ВИДНО (read_committed), relay повторяет ВСЮ
 *       группу — в итоге каждое событие ровно один раз;</li>
 *   <li>сбой ПОСЛЕ commit транзакции, до пометки PROCESSED (after-publish):
 *       relay публикует группу ВТОРОЙ раз (at-least-once на уровне outbox
 *       сохраняется — транзакция не закрывает это окно); consumer
 *       (payment-service) дубль гасит по eventId: один Payment, один
 *       маркер, один PaymentCompleted.</li>
 * </ol>
 *
 * <p>Без Docker-демона тесты класса пропускаются автоматически.
 */
@EnabledIf("com.example.mq.order.test.DockerCondition#isDockerAvailable")
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class TransactionalOutboxIntegrationTest {

    static final PostgreSQLContainer<?> PG = new PostgreSQLContainer<>("postgres:16-alpine")
            .withDatabaseName("orderdb")
            .withInitScript("test-postgres-init.sql"); // создаст и paymentdb

    static final KafkaContainer KAFKA = new KafkaContainer(
            org.testcontainers.utility.DockerImageName.parse("apache/kafka:3.7.0"));

    static ConfigurableApplicationContext paymentApp;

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
                            // read_committed: транзакционный outbox рядом
                            "--app.mq.consumer.kafka.isolation-level=read_committed",
                            "--app.mq.retry.backoff-base=200ms",
                            "--app.mq.retry.max-retries=2",
                            "--logging.level.root=WARN"));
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
        registry.add("app.outbox.poll-interval", () -> "300");
        // большой backoff: в тесте mid-transaction нужен устойчивый «окно
        // между abort и retry» — второе открытие транзакции не раньше ~3 с
        registry.add("app.outbox.backoff-base", () -> "3s");
        registry.add("app.outbox.max-retries", () -> "10");
        // ===== этап 13: transactional outbox включён =====
        registry.add("app.outbox.transactional", () -> "true");
        registry.add("app.outbox.transaction-timeout", () -> "10s");
        // consumer order-service (PaymentCompleted и др.) — read_committed:
        // транзакционные события видит только после commit
        registry.add("app.mq.consumer.kafka.isolation-level", () -> "read_committed");
    }

    private static String jdbcUrl(String db) {
        return "jdbc:postgresql://" + PG.getHost() + ":" + PG.getMappedPort(5432) + "/" + db;
    }

    @Autowired
    private TestRestTemplate rest;

    @Autowired
    private JdbcTemplate jdbc;

    // ============================ ТЕСТЫ ============================

    /**
     * 1) Два события одного агрегата — одна транзакция.
     *    OrderCreated + OrderCancelled (create -> cancel) закоммичиваются
     *    одним commit'ом: read_committed consumer видит OrderCreated —
     *    и в тот же момент OrderCancelled уже там (атомарная видимость),
     *    по одной записи каждого, дублей нет.
     */
    @Test
    void twoEventsOneAggregate_oneTransaction_visibleAtomically_onceEach() throws Exception {
        // пауза relay: ОБА события накопятся в outbox и уйдут ОДНИМ
        // батчем -> одной транзакцией (детерминированная атомарность)
        pauseRelay();
        String orderId;
        try {
            orderId = createOrder("tx-atomic", "100.00");
            cancelOrder(orderId);
        } finally {
            resumeRelay();
        }

        await().atMost(30, TimeUnit.SECONDS).pollInterval(300, TimeUnit.MILLISECONDS)
                .until(() -> "PROCESSED".equals(outboxStatus(orderId, "ORDER_CREATED"))
                        && "PROCESSED".equals(outboxStatus(orderId, "ORDER_CANCELLED")));

        // read_committed: OrderCreated виден
        await().atMost(10, TimeUnit.SECONDS).pollInterval(300, TimeUnit.MILLISECONDS)
                .until(() -> committedCount(orderId, "OrderCreated") == 1);
        // атомарность: в тот же момент (та же транзакция) виден и OrderCancelled
        await().atMost(5, TimeUnit.SECONDS).pollInterval(200, TimeUnit.MILLISECONDS)
                .until(() -> committedCount(orderId, "OrderCancelled") == 1);

        assertThat(committedCount(orderId, "OrderCreated")).isEqualTo(1);
        assertThat(committedCount(orderId, "OrderCancelled")).isEqualTo(1);

        // consumer отработал оба события (read_committed не «свернул» доставку)
        await().atMost(30, TimeUnit.SECONDS).pollInterval(500, TimeUnit.MILLISECONDS)
                .until(() -> "REFUNDED".equals(paymentStatus(orderId)));
        assertThat(paymentCount(orderId)).isEqualTo(1);
    }

    /**
     * 2) Сбой ВНУТРИ транзакции (mid-transaction): транзакция abort'ится.
     *    a) сразу после срыва relay НИ ОДНА запись группы не видна
     *       read_committed consumer'у (abort скрывает даже то, что уже
     *       было отправлено в транзакцию);
     *    b) relay повторяет ВСЮ группу (атомарность: все или ноль) —
     *       в итоге каждое событие ровно ОДИН раз, дублей в топике нет.
     */
    @Test
    void midTransactionFault_groupAborted_invisibleThenRetried_exactlyOnce() throws Exception {
        arm("/internal/outbox/fault/mid-transaction");
        pauseRelay();
        String orderId;
        try {
            orderId = createOrder("tx-mid", "100.00");
            cancelOrder(orderId);
        } finally {
            resumeRelay(); // следующий батч: оба события одной группы
        }

        // 1-я попытка relay: транзакция abort'нута — retry_count вырос,
        // записи PENDING. Второй попытки ещё не будет (backoff 3 с),
        // поэтому у нас есть устойчивое окно для проверки «не видно».
        await().atMost(30, TimeUnit.SECONDS).pollInterval(300, TimeUnit.MILLISECONDS)
                .until(() -> outboxRetryCount(orderId, "ORDER_CREATED") >= 1);

        // abort: read_committed НЕ видит ни OrderCreated, ни OrderCancelled
        // (даже то, что уже было отправлено внутри транзакции)
        assertThat(committedCount(orderId, "OrderCreated"))
                .as("abort: ни одной записи группы не видно (read_committed)").isZero();
        assertThat(committedCount(orderId, "OrderCancelled"))
                .as("abort: ни одной записи группы не видно (read_committed)").isZero();

        // 2-я попытка: транзакция закоммичена — оба события видны, по одному
        await().atMost(30, TimeUnit.SECONDS).pollInterval(500, TimeUnit.MILLISECONDS)
                .until(() -> "PROCESSED".equals(outboxStatus(orderId, "ORDER_CREATED"))
                        && "PROCESSED".equals(outboxStatus(orderId, "ORDER_CANCELLED")));
        assertThat(committedCount(orderId, "OrderCreated"))
                .as("после retry: ровно одно событие (abort не оставил хвостов)").isEqualTo(1);
        assertThat(committedCount(orderId, "OrderCancelled")).isEqualTo(1);
        disarm("/internal/outbox/fault/mid-transaction");
    }

    /**
     * 3) Сбой ПОСЛЕ commit транзакции, до пометки PROCESSED (after-publish):
     *    окно at-least-once сохраняется и в transactional-режиме — relay
     *    публикует группу ВТОРОЙ раз (2 записи с одним eventId в топике).
     *    Consumer (payment-service) дубль гасит по маркеру eventId
     *    (бизнес-идемпотентность, этап 6): один Payment, один маркер,
     *    один PaymentCompleted.
     */
    @Test
    void afterPublishCrash_groupRepublished_consumerProcessesOnce() throws Exception {
        arm("/internal/outbox/fault/after-publish");
        try {
            String orderId = createOrder("tx-after", "100.00");

            // 1-й проход: commit транзакции + «краш» (без пометки);
            // 2-й: републикация + PROCESSED
            await().atMost(30, TimeUnit.SECONDS).pollInterval(300, TimeUnit.MILLISECONDS)
                    .until(() -> "PROCESSED".equals(outboxStatus(orderId, "ORDER_CREATED")));

            // at-least-once: событие в топике ДВАЖДЫ (один eventId)
            assertThat(committedCount(orderId, "OrderCreated"))
                    .as("репликация: 2 записи (at-least-once, транзакция не закрывает окно)").isEqualTo(2);

            // consumer дубль не переработал: бизнес-эффект один
            await().atMost(30, TimeUnit.SECONDS).pollInterval(500, TimeUnit.MILLISECONDS)
                    .until(() -> "PAID".equals(orderStatus(orderId)));
            assertThat(paymentCount(orderId)).as("ровно один Payment").isEqualTo(1);
            assertThat(paymentMarkerCount(orderId)).as("ровно один маркер eventId").isEqualTo(1);
            assertThat(rawCount(KafkaConstants.PAYMENTS_EVENTS_TOPIC, orderId, "PaymentCompleted"))
                    .as("ровно один PaymentCompleted").isEqualTo(1);
            Thread.sleep(1000); // даём «лишним» обработкам дойти до DLT, если бы были
            assertThat(rawCount(KafkaConstants.ORDERS_EVENTS_DLT, orderId, "OrderCreated"))
                    .as("дубль не попал в DLT").isZero();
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

    private void cancelOrder(String orderId) {
        ResponseEntity<Map> cancelled =
                rest.exchange("/api/orders/" + orderId + "/cancel",
                        HttpMethod.POST, null, Map.class);
        assertThat(cancelled.getStatusCode().value())
                .as("отмена CREATED-заказа: 200, статус CANCELLED").isLessThan(300);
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

    private void pauseRelay() {
        arm("/internal/outbox/relay/pause");
    }

    private void resumeRelay() {
        rest.exchange("/internal/outbox/relay/pause", HttpMethod.DELETE, null, Void.class);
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

    // ============================ ХЕлПЕРЫ: Kafka (read_committed) ============================

    /**
     * Сколько записей с key=orderId и eventType в value видно
     * READ_COMMITTED consumer'у (транзакционные — только после commit).
     */
    private int committedCount(String orderId, String eventType) {
        return rawCount(KafkaConstants.ORDERS_EVENTS_TOPIC, orderId, eventType);
    }

    /** Полное чтение топика (read_committed) с фильтром key + value. */
    private int rawCount(String topic, String key, String valueContains) {
        long total = endOffset(topic);
        int count = 0;
        long deadline = System.currentTimeMillis() + 15_000;
        try (KafkaConsumer<String, String> consumer = readCommittedConsumer(topic)) {
            long seen = 0;
            while (seen < total && System.currentTimeMillis() < deadline) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
                for (ConsumerRecord<String, String> r : records) {
                    if (key.equals(r.key()) && r.value().contains(valueContains)) {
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
            if (!admin.listTopics().names().get(10, TimeUnit.SECONDS).contains(topic)) {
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

    private KafkaConsumer<String, String> readCommittedConsumer(String topic) {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "it-tx-outbox-" + UUID.randomUUID());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        // этап 13: видеть ТОЛЬКО записи закоммиченных транзакций
        props.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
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
