package com.example.mq.order.api;

import com.example.mq.common.KafkaConstants;
import com.example.mq.payment.PaymentApplication;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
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
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.containers.PostgreSQLContainer;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
/**
 * E2E-тест этапа 5 (Kafka): order-service + payment-service в одной JVM,
 * реальные PostgreSQL (2 БД) и Apache Kafka (Testcontainers):
 *
 * <pre>
 * order-service (REST, :random)
 *   └── POST /api/orders -> OrderCreated -> topic orders.events [key = orderId]
 * payment-service (:random, Kafka-режим)
 *   ├── consumer group payments-group: orders.events
 *   │     -> платёж COMPLETED (paymentdb)
 *   └── PaymentCompleted -> topic payments.events [key = orderId]
 * order-service (продолжение)
 *   └── consumer group orders-group: payments.events
 *         -> заказ PAID
 * </pre>
 *
 * Проверяем:
 * <ol>
 *   <li>полный путь OrderCreated → платёж → PaymentCompleted → заказ PAID;</li>
 *   <li>один orderId → одна партиция (порядок одного заказа);</li>
 *   <li>разные orderId → разные партиции (распределение нагрузки);</li>
 *   <li>два consumer'а в одной группе делят партиции (scale-out);</li>
 *   <li>перезапуск consumer'а — продолжение с закоммиченного offset;</li>
 *   <li>transient-ошибка → retry → DLT (orders.events.dlt);</li>
 *   <li>non-retryable-ошибка → сразу DLT.</li>
 * </ol>
 *
 * Без Docker-демона тесты класса пропускаются автоматически.
 */
@EnabledIf("com.example.mq.order.test.DockerCondition#isDockerAvailable")
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class KafkaIntegrationTest {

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
                            // быстрый retry для DLT-тестов: 200ms, 400ms (вместо 1s, 2s, 4s)
                            "--app.mq.retry.backoff-base=200ms",
                            "--app.mq.retry.max-retries=2",
                            "--logging.level.root=WARN"));

            paymentBaseUrl = "http://localhost:"
                    + paymentApp.getEnvironment().getProperty("local.server.port", Integer.class);
        }
    }

    private static String[] kafkaArgs(String... extra) {
        List<String> all = new ArrayList<>(List.of(
                // Kafka-режим: RabbitMQ-транспорт выключен, Kafka включён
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
        // order-service в Kafka-режиме (тот же брокер, что и paymentApp)
        registry.add("app.rabbitmq.enabled", () -> "false");
        registry.add("app.kafka.enabled", () -> "true");
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
    }

    /** jdbc-url к нужной БД на общем Testcontainers-PostgreSQL. */
    private static String jdbcUrl(String db) {
        return "jdbc:postgresql://" + PG.getHost() + ":" + PG.getMappedPort(5432) + "/" + db;
    }

    @Autowired
    private TestRestTemplate rest;

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    // ============================ ТЕСТЫ ============================

    /**
     * 1) Полный путь: OrderCreated (orders.events) → payment-service
     *    (payment COMPLETED) → PaymentCompleted (payments.events) →
     *    order-service (заказ PAID).
     */
    @Test
    void fullPath_orderCreatedPaymentPaymentCompleted_orderPaid() throws Exception {
        String orderId = createOrder("kafka-full-" + UUID.randomUUID(), "100.00");

        await().atMost(20, TimeUnit.SECONDS).pollInterval(300, TimeUnit.MILLISECONDS)
                .until(() -> "PAID".equals(orderStatus(orderId)));
        assertThat(paymentStatus(orderId)).isEqualTo("COMPLETED");

        // оба топика реально не пусты: OrderCreated и PaymentCompleted в них были
        assertThat(totalRecords(KafkaConstants.ORDERS_EVENTS_TOPIC)).isGreaterThanOrEqualTo(1);
        assertThat(totalRecords(KafkaConstants.PAYMENTS_EVENTS_TOPIC)).isGreaterThanOrEqualTo(1);
    }

    /**
     * 2) Ключ orderId: N сообщений с ОДНИМ ключом → все в одну партицию.
     *    Это и есть гарантия порядка событий одного заказа: внутри
     *    партиции сообщения читаются строго в порядке записи (FIFO).
     */
    @Test
    void sameOrderId_alwaysLandsInTheSamePartition() throws Exception {
        String key = "same-order-" + UUID.randomUUID();
        Set<Integer> partitions = new HashSet<>();
        for (int i = 0; i < 5; i++) {
            partitions.add(send(kafkaTemplate, KafkaConstants.ORDERS_EVENTS_TOPIC,
                    key, "{\"n\":" + i + "}").partition());
        }
        assertThat(partitions).hasSize(1)
                .as("все сообщения одного orderId должны быть в одной партиции");
    }

    /**
     * 3) Разные orderId (разные ключи) → сообщения РАСПРЕДЕЛЯЮТСЯ по
     *    партициям (murmur2(key) % N). Assert «могут попасть в разные» —
     *    проверяем, что хотя бы две партиции заняты (при 32 разных ключах
     *    и 3 партициях фактически занимают все).
     */
    @Test
    void differentOrderIds_areSpreadAcrossPartitions() throws Exception {
        int partitionCount = partitionCount(KafkaConstants.ORDERS_EVENTS_TOPIC);
        Set<Integer> partitions = new HashSet<>();
        for (int i = 0; i < 32; i++) {
            partitions.add(send(kafkaTemplate, KafkaConstants.ORDERS_EVENTS_TOPIC,
                    "spread-" + UUID.randomUUID() + "-" + i, "{\"n\":" + i + "}").partition());
        }
        assertThat(partitions).hasSizeGreaterThan(1)
                .as("разные orderId должны распределяться по партициям (занято %s из %s)",
                        partitions.size(), partitionCount);
    }

    /**
     * 4) Consumer group: ДВА consumer'а в одной группе делят партиции —
     *    каждый получает часть, вместе покрывают все партиции, пересечения
     *    нет (scale-out: два процесса читают один поток, каждое сообщение —
     *    ровно у одного).
     */
    @Test
    void twoConsumersInOneGroup_receiveDifferentPartitions() throws Exception {
        String group = "it-two-consumers-" + UUID.randomUUID();
        try (KafkaConsumer<String, String> a = rawConsumer(group);
             KafkaConsumer<String, String> b = rawConsumer(group)) {

            await().atMost(30, TimeUnit.SECONDS).pollInterval(500, TimeUnit.MILLISECONDS)
                    .until(() -> {
                        pollQuietly(a);
                        pollQuietly(b);
                        return !a.assignment().isEmpty() && !b.assignment().isEmpty();
                    });

            Set<Integer> pa = new HashSet<>();
            a.assignment().forEach(p -> pa.add(p.partition()));
            Set<Integer> pb = new HashSet<>();
            b.assignment().forEach(p -> pb.add(p.partition()));

            // нет пересечения: партиция обслуживается ровно одним consumer'ом
            Set<Integer> intersection = new HashSet<>(pa);
            intersection.retainAll(pb);
            assertThat(intersection)
                    .as("пересечение assignment двух consumer'ов одной группы")
                    .isEmpty();

            // вместе покрывают ВСЕ партиции топика
            Set<Integer> union = new HashSet<>(pa);
            union.addAll(pb);
            Set<Integer> all = new HashSet<>();
            for (int p : allPartitions(KafkaConstants.ORDERS_EVENTS_TOPIC)) {
                all.add(p);
            }
            assertThat(union).isEqualTo(all);
        }
    }

    /**
     * 5) Ручное управление offset: consumer прочитал 1-е сообщение и
     *    закоммитил offset. После «перезапуска» (новый consumer в той же
     *    группе) чтение продолжается СО 2-го сообщения — ни дубля, ни
     *    пропуска. Топик выделенный (1 партиция), чтобы в нём не было
     *    чужих сообщений.
     */
    @Test
    void consumerRestart_continuesFromCommittedOffset() throws Exception {
        String topic = "it.offset-restart." + UUID.randomUUID();
        createTopic(topic, 1);
        String group = "it-offset-restart-" + UUID.randomUUID();
        String key = "restart-" + UUID.randomUUID();
        String first = "{\"which\":\"first\"}";
        String second = "{\"which\":\"second\"}";

        Map<String, Object> producerProps = producerProps();
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(producerProps)) {
            producer.send(new ProducerRecord<>(topic, key, first));
        }

        String readValue;
        try (KafkaConsumer<String, String> c1 = rawConsumer(topic, group)) {
            ConsumerRecord<String, String> rec = awaitRecord(c1, topic);
            readValue = rec.value();
            // Ручной коммит offset (аналог Acknowledgment.acknowledge() в listener'ах)
            c1.commitSync(Map.of(
                    new org.apache.kafka.common.TopicPartition(topic, rec.partition()),
                    new OffsetAndMetadata(rec.offset() + 1)));
        }
        assertThat(readValue).isEqualTo(first);

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(producerProps)) {
            producer.send(new ProducerRecord<>(topic, key, second));
        }

        // «Перезапуск»: новый consumer, та же группа — читает со 2-го offset
        try (KafkaConsumer<String, String> c2 = rawConsumer(topic, group)) {
            ConsumerRecord<String, String> rec = awaitRecord(c2, topic);
            assertThat(rec.value()).isEqualTo(second)
                    .as("после коммита 1-го offset «перезапущенный» consumer должен "
                            + "продолжить со 2-го сообщения, а не перечитывать 1-е");
        }
    }

    /**
     * 6) Transient-ошибка (шлюз «падает»): listener payment-service
     *    повторяет обработку в памяти (backoff 200ms/400ms, max-retries=2),
     *    после исчерпания — сообщение в DLT orders.events.dlt.
     *    Этап 6: вся обработка (платёж + маркер eventId) — в одной
     *    транзакции, откатывается целиком: ни строки платёжа (даже PENDING),
     *    ни маркера не остаётся; заказ — CREATED.
     */
    @Test
    void transientError_retriesThenGoesToDlt() {
        TestRestTemplate paymentRest = new TestRestTemplate();
        try {
            assertThat(paymentRest.exchange(paymentBaseUrl + "/internal/simulator/fail-all",
                    HttpMethod.POST, null, Void.class).getStatusCode().value()).isEqualTo(204);

            String orderId = createOrder("kafka-transient-" + UUID.randomUUID(), "600.00");

            // DLT: сообщение с причиной «transient-retries-exhausted», key = orderId
            ConsumerRecord<String, String> dead = awaitRecordInDlt(
                    KafkaConstants.ORDERS_EVENTS_DLT, orderId);
            String reason = headerValue(dead, KafkaConstants.DL_REASON_HEADER);
            assertThat(reason).startsWith("transient-retries-exhausted");
            assertThat(headerValue(dead, KafkaConstants.DL_SOURCE_TOPIC_HEADER))
                    .isEqualTo(KafkaConstants.ORDERS_EVENTS_TOPIC);

            // этап 6: платёжная транзакция откатилась целиком (вместе с маркером)
            // — строки платёжа нет вообще, заказ CREATED
            assertThat(paymentStatus(orderId)).isNull();
            assertThat(orderStatus(orderId)).isEqualTo("CREATED");
        } finally {
            paymentRest.exchange(paymentBaseUrl + "/internal/simulator/fail-all",
                    HttpMethod.DELETE, null, Void.class);
        }
    }

    /**
     * 7) Non-retryable-ошибка (шлюз «отклоняет»): retry не имеет смысла —
     *    сразу DLT orders.events.dlt с причиной non-retryable.
     *    Платёж FAILED, заказ остаётся CREATED.
     */
    @Test
    void nonRetryableError_goesToDltImmediately() {
        TestRestTemplate paymentRest = new TestRestTemplate();
        try {
            assertThat(paymentRest.exchange(paymentBaseUrl + "/internal/simulator/decline-all",
                    HttpMethod.POST, null, Void.class).getStatusCode().value()).isEqualTo(204);

            String orderId = createOrder("kafka-declined-" + UUID.randomUUID(), "700.00");

            ConsumerRecord<String, String> dead = awaitRecordInDlt(
                    KafkaConstants.ORDERS_EVENTS_DLT, orderId);
            assertThat(headerValue(dead, KafkaConstants.DL_REASON_HEADER))
                    .startsWith("non-retryable");
            assertThat(paymentStatus(orderId)).isEqualTo("FAILED");
            assertThat(orderStatus(orderId)).isEqualTo("CREATED");
        } finally {
            paymentRest.exchange(paymentBaseUrl + "/internal/simulator/decline-all",
                    HttpMethod.DELETE, null, Void.class);
        }
    }

    // ============================ ХЕЛПЕРЫ ============================

    private String createOrder(String correlationId, String amount) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        headers.set("X-Correlation-Id", correlationId);
        ResponseEntity<Map> created = rest.exchange(
                "/api/orders", HttpMethod.POST,
                new HttpEntity<>(Map.of("customerId", "kafka-cust",
                        "amount", new BigDecimal(amount)),
                        headers),
                Map.class);
        assertThat(created.getStatusCode().value()).isEqualTo(201);
        return created.getBody().get("id").toString();
    }

    private String orderStatus(String orderId) {
        Map body = rest.getForEntity("/api/orders/" + orderId, Map.class).getBody();
        return body == null ? null : String.valueOf(body.get("status"));
    }

    private String paymentStatus(String orderId) {
        return (String) jdbcOneIn("paymentdb",
                "SELECT status FROM payments WHERE order_id = ?", orderId);
    }

    private Object jdbcOneIn(String db, String sql, String uuidArg) {
        try (Connection c = DriverManager.getConnection(jdbcUrl(db),
                PG.getUsername(), PG.getPassword());
             PreparedStatement ps = c.prepareStatement(sql)) {
            ps.setObject(1, UUID.fromString(uuidArg));
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getObject(1) : null;
            }
        } catch (Exception e) {
            throw new AssertionError("Cannot query " + db, e);
        }
    }

    // ---------- Kafka-хелперы ----------

    private org.apache.kafka.clients.producer.RecordMetadata send(
            KafkaTemplate<String, String> template, String topic, String key, String value)
            throws Exception {
        org.springframework.kafka.support.SendResult<String, String> result =
                template.send(new ProducerRecord<>(topic, key, value))
                        .get(10, TimeUnit.SECONDS);
        return result.getRecordMetadata();
    }

    private Map<String, Object> producerProps() {
        Map<String, Object> props = new HashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        return props;
    }

    /** «Голый» consumer (без Spring) — для тестов групп и offset'ов. */
    private KafkaConsumer<String, String> rawConsumer(String topic, String groupId) {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        // offset'ов нет / group новая — читаем с самого начала
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 5);
        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);
        consumer.subscribe(List.of(topic));
        return consumer;
    }

    private KafkaConsumer<String, String> rawConsumer(String groupId) {
        return rawConsumer(KafkaConstants.ORDERS_EVENTS_TOPIC, groupId);
    }

    private void pollQuietly(KafkaConsumer<String, String> consumer) {
        try {
            consumer.poll(Duration.ofMillis(500));
        } catch (org.apache.kafka.common.KafkaException e) {
            // во время rebalance poll может бросить — не страшно для await-цикла
        }
    }

    private ConsumerRecord<String, String> awaitRecord(
            KafkaConsumer<String, String> consumer, String topic) {
        return await().atMost(20, TimeUnit.SECONDS).pollInterval(200, TimeUnit.MILLISECONDS)
                .until(() -> {
                    ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
                    for (ConsumerRecord<String, String> r : records) {
                        if (topic.equals(r.topic())) {
                            return r;
                        }
                    }
                    return null;
                }, java.util.Objects::nonNull);
    }

    /** Ждём в DLT сообщение с нужным key (orderId). */
    private ConsumerRecord<String, String> awaitRecordInDlt(String dltTopic, String orderId) {
        try (KafkaConsumer<String, String> consumer = dltConsumer(dltTopic)) {
            return await().atMost(25, TimeUnit.SECONDS).pollInterval(300, TimeUnit.MILLISECONDS)
                    .until(() -> {
                        ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
                        for (ConsumerRecord<String, String> r : records) {
                            if (orderId.equals(r.key())) {
                                return r;
                            }
                        }
                        return null;
                    }, java.util.Objects::nonNull);
        }
    }

    private KafkaConsumer<String, String> dltConsumer(String topic) {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "it-dlt-read-" + UUID.randomUUID());
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);
        consumer.subscribe(List.of(topic));
        return consumer;
    }

    private static String headerValue(ConsumerRecord<String, String> record, String name) {
        Header header = record.headers().lastHeader(name);
        return header == null || header.value() == null
                ? null : new String(header.value(), StandardCharsets.UTF_8);
    }

    private int partitionCount(String topic) throws Exception {
        return allPartitions(topic).length;
    }

    private void createTopic(String topic, int partitions) throws Exception {
        try (Admin admin = Admin.create(Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers()))) {
            admin.createTopics(List.of(new NewTopic(topic, partitions, (short) 1)))
                    .all().get(10, TimeUnit.SECONDS);
        }
    }

    private int[] allPartitions(String topic) throws Exception {
        try (Admin admin = Admin.create(Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers()))) {
            return admin.describeTopics(List.of(topic)).topicNameValues()
                    .get(topic).get().partitions().stream()
                    .mapToInt(TopicPartitionInfo::partition)
                    .sorted().toArray();
        }
    }

    private long totalRecords(String topic) throws Exception {
        long sum = 0;
        for (int p : allPartitions(topic)) {
            sum += endOffset(topic, p);
        }
        return sum;
    }

    private long endOffset(String topic, int partition) throws Exception {
        try (Admin admin = Admin.create(Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers()))) {
            org.apache.kafka.common.TopicPartition tp =
                    new org.apache.kafka.common.TopicPartition(topic, partition);
            return admin.listOffsets(Map.of(tp, OffsetSpec.latest()))
                    .all().get().get(tp).offset();
        }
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
