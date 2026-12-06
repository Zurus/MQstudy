package com.example.mq.payment.api;

import com.example.mq.common.KafkaConstants;
import com.example.mq.common.OrderCreatedEvent;
import com.example.mq.common.metrics.ConsumerMetrics;
import com.example.mq.payment.PaymentApplication;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIf;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * E2E-тест этапа 8F (recovery, replay, восстановление после сбоев) на
 * реальном Kafka + PostgreSQL (Testcontainers) с настоящим payment-service
 * в той же JVM.
 *
 * <p>Сценарии (требования этапа 8F):
 * <ol>
 *   <li><b>Рестарт consumer'а — без потери событий.</b> Listener
 *       остановлен (аналог упавшего процесса), события публикуются.
 *       После восстановления consumer обработал ВСЕ накопленные
 *       (committed offset сохранён — ни пропуска);</li>
 *   <li><b>Рестарт consumer'а — без дублей.</b> Рестарт «на лету» (часть
 *       событий уже обработана, часть в полете): ровно один платёж, один
 *       маркер eventId, один PaymentCompleted на заказ (at-least-once +
 *       идемпотентность по eventId, этап 6);</li>
 *   <li><b>Рестарт процесса (consumer + producer).</b> Контекст приложения
 *       закрыт (producer payment-events тоже мёртв); события копятся в
 *       Kafka; новый процесс (та же consumer group) продолжает с
 *       закоммиченного offset — без потерь и дублей;</li>
 *   <li><b>Рестарт Kafka.</b> Брокер остановлен/запущен (данные в
 *       контейнере сохранены); события, опубликованные после
 *       восстановления, доставлены; старые заказы не затронуты — ни
 *       потерь, ни дублей;</li>
 *   <li><b>Рестарт PostgreSQL.</b> БД мёртва: события уходят в DLT
 *       (RETRY_EXHAUSTED) — НЕ теряются. БД вернулась: точечный replay из
 *       DLT по eventId обрабатывает их ровно один раз (идемпотентный
 *       replay — повторный вызов ничего не меняет);</li>
 *   <li><b>Сводка восстановления.</b> GET /internal/recovery: процесс
 *       (startedAt/uptime), размеры DLT; метрика mq.recovery.* в
 *       actuator'е.</li>
 * </ol>
 *
 * <p>Без Docker-демона класс пропускается (DockerCondition).
 */
@EnabledIf("com.example.mq.payment.test.DockerCondition#isDockerAvailable")
class RecoveryIntegrationTest {

    static final PostgreSQLContainer<?> PG =
            new PostgreSQLContainer<>("postgres:16-alpine").withDatabaseName("paymentdb");

    static final KafkaContainer KAFKA = new KafkaContainer(
            DockerImageName.parse("apache/kafka:3.7.0"));

    static ConfigurableApplicationContext app;
    static String baseUrl;
    static Producer<String, String> producer;
    static ConsumerMetrics metrics;
    static KafkaListenerEndpointRegistry listenerRegistry;

    static final ObjectMapper MAPPER = new ObjectMapper()
            .findAndRegisterModules()
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);

    static {
        if (DockerClientFactory.instance().isDockerAvailable()) {
            PG.start();
            KAFKA.start();
            startApp();

            Map<String, Object> props = new HashMap<>();
            props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
            props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
            props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
            props.put(ProducerConfig.ACKS_CONFIG, "all");
            producer = new KafkaProducer<>(props);
        }
    }

    private static void startApp() {
        app = new SpringApplicationBuilder(PaymentApplication.class)
                .web(WebApplicationType.SERVLET)
                .run(
                        "--server.port=0",
                        "--app.rabbitmq.enabled=false",
                        "--app.kafka.enabled=true",
                        "--spring.kafka.bootstrap-servers=" + KAFKA.getBootstrapServers(),
                        "--spring.datasource.url=" + PG.getJdbcUrl().replace("/postgres", "/paymentdb"),
                        "--spring.datasource.username=" + PG.getUsername(),
                        "--spring.datasource.password=" + PG.getPassword(),
                        // быстрый bounded retry: transient-сбои быстро уходят в DLT
                        "--app.mq.retry.backoff-base=100ms",
                        "--app.mq.retry.max-retries=2",
                        // выборка lag: тесты видят рост/падение lag
                        "--app.mq.metrics.sampler-interval=500ms",
                        "--logging.level.root=WARN");
        baseUrl = "http://localhost:"
                + app.getEnvironment().getProperty("local.server.port", Integer.class);
        metrics = app.getBean(ConsumerMetrics.class);
        listenerRegistry = app.getBean(KafkaListenerEndpointRegistry.class);
    }

    @AfterAll
    static void shutdown() {
        if (producer != null) {
            producer.close();
        }
        if (app != null) {
            app.close();
        }
        if (KAFKA.isRunning()) {
            KAFKA.stop();
        }
        if (PG.isRunning()) {
            PG.stop();
        }
    }

    // ============================ ТЕСТЫ ============================

    /**
     * 8F.1) Рестарт consumer'а: события, опубликованные пока consumer
     * мёртв, НЕ теряются — обработаны после восстановления
     * (committed offset + auto.offset.reset=earliest).
     */
    @Test
    void consumerRestart_noEventLoss() throws Exception {
        List<UUID> orderIds = fiveOrders();

        MessageListenerContainer container = containerFor(KafkaConstants.PAYMENTS_CONSUMER_GROUP);
        container.stop();
        try {
            for (UUID orderId : orderIds) {
                produceOrderCreated(orderId, "cust-8f-restart");
            }
            // consumer мёртв — сообщения копятся в Kafka (lag растёт)
            await().atMost(20, TimeUnit.SECONDS).pollInterval(300, TimeUnit.MILLISECONDS)
                    .until(() -> metrics.totalLag() >= orderIds.size());
            Thread.sleep(1500);
            assertThat(ourCompletedCount(orderIds))
                    .as("consumer остановлен — ничего ещё не обработано").isZero();
        } finally {
            container.start();
        }

        // все 5 обработаны без потерь; lag снова 0
        await().atMost(60, TimeUnit.SECONDS).pollInterval(300, TimeUnit.MILLISECONDS)
                .until(() -> ourCompletedCount(orderIds) >= orderIds.size());
        await().atMost(30, TimeUnit.SECONDS).pollInterval(300, TimeUnit.MILLISECONDS)
                .until(() -> metrics.totalLag() == 0);
    }

    /**
     * 8F.2) Рестарт consumer'а «на лету»: часть событий уже обработана,
     * часть ещё нет. Ни потеря, ни дубль: ровно один Payment, один
     * маркер eventId, один PaymentCompleted на заказ.
     */
    @Test
    void consumerRestart_noDuplicates() throws Exception {
        List<UUID> orderIds = fiveOrders();

        // первая партия обработана полностью
        for (UUID orderId : orderIds) {
            produceOrderCreated(orderId, "cust-8f-inflight");
        }
        await().atMost(60, TimeUnit.SECONDS).pollInterval(300, TimeUnit.MILLISECONDS)
                .until(() -> ourCompletedCount(orderIds) >= orderIds.size());

        // «падение в полете»: останавливаем consumer и публикуем новые
        MessageListenerContainer container = containerFor(KafkaConstants.PAYMENTS_CONSUMER_GROUP);
        container.stop();
        try {
            for (UUID orderId : orderIds) {
                produceOrderCreated(orderId, "cust-8f-inflight-2");
            }
            Thread.sleep(1000);
        } finally {
            container.start();
        }

        await().atMost(60, TimeUnit.SECONDS).pollInterval(300, TimeUnit.MILLISECONDS)
                .until(() -> ourCompletedCount(orderIds) >= orderIds.size());
        await().atMost(30, TimeUnit.SECONDS).pollInterval(300, TimeUnit.MILLISECONDS)
                .until(() -> metrics.totalLag() == 0);

        assertExactlyOncePerOrder(orderIds);
    }

    /**
     * 8F.3) Рестарт ПРОЦЕССА (consumer и producer вместе): контекст
     * закрыт, события публикуются в «пустоту»; новый процесс с той же
     * consumer group продолжает с закоммиченного offset. Без потерь и
     * дублей; producer (PaymentCompleted) снова работает после старта.
     */
    @Test
    void processRestart_consumerAndProducer_noLossNoDuplicates() throws Exception {
        List<UUID> orderIds = List.of(UUID.randomUUID(), UUID.randomUUID(),
                UUID.randomUUID());

        app.close();
        app = null;
        Thread.sleep(1500); // consumer group покинули все участники

        for (UUID orderId : orderIds) {
            produceOrderCreated(orderId, "cust-8f-process");
        }

        // новый процесс (та же группа, тот же DSN)
        startApp();

        await().atMost(90, TimeUnit.SECONDS).pollInterval(500, TimeUnit.MILLISECONDS)
                .until(() -> ourCompletedCount(orderIds) >= orderIds.size());
        await().atMost(30, TimeUnit.SECONDS).pollInterval(300, TimeUnit.MILLISECONDS)
                .until(() -> metrics.totalLag() == 0);
        assertExactlyOncePerOrder(orderIds);
    }

    /**
     * 8F.4) Рестарт Kafka: брокер остановлен (consumer/producer
     * application'а в этом окне не работают), данные контейнера не
     * теряются. После старта брокера события, опубликованные «после»,
     * доставлены; старые заказы не переработаны повторно — ни потерь,
     * ни дублей.
     */
    @Test
    void kafkaRestart_noLossNoDuplicates() throws Exception {
        // «до» рестарта: два заказа обработаны штатно
        List<UUID> before = List.of(UUID.randomUUID(), UUID.randomUUID());
        for (UUID orderId : before) {
            produceOrderCreated(orderId, "cust-8f-kafka-before");
        }
        await().atMost(60, TimeUnit.SECONDS).pollInterval(300, TimeUnit.MILLISECONDS)
                .until(() -> ourCompletedCount(before) >= before.size());

        KAFKA.stop();
        try {
            Thread.sleep(2000); // consumer/producer application'а «молчат»
        } finally {
            KAFKA.start();
        }

        // «после» рестарта: три новых заказа
        List<UUID> after = List.of(UUID.randomUUID(), UUID.randomUUID(),
                UUID.randomUUID());
        for (UUID orderId : after) {
            produceOrderCreated(orderId, "cust-8f-kafka-after");
        }

        List<UUID> all = java.util.stream.Stream.concat(before.stream(), after.stream())
                .toList();
        await().atMost(90, TimeUnit.SECONDS).pollInterval(500, TimeUnit.MILLISECONDS)
                .until(() -> ourCompletedCount(all) >= all.size());
        await().atMost(30, TimeUnit.SECONDS).pollInterval(300, TimeUnit.MILLISECONDS)
                .until(() -> metrics.totalLag() == 0);
        assertExactlyOncePerOrder(all);
    }

    /**
     * 8F.5) Рестарт PostgreSQL: БД мёртва, брокер жив. События
     * обработать нельзя: bounded retry исчерпан -> DLT (RETRY_EXHAUSTED),
     * событие НЕ потеряно (оно в DLT, ack получен — партиция не
     * заблокирована). БД вернулась: точечный replay из DLT по eventId
     * (POST /internal/dlq/orders.events.dlt/replay {"eventIds": [...]})
     * -> события обработаны ровно один раз; повторный replay — no-op
     * (идемпотентный replay, требование этапа).
     */
    @Test
    void postgresRestart_noLoss_dlqReplayProcessesExactlyOnce() throws Exception {
        List<UUID> orderIds = List.of(UUID.randomUUID(), UUID.randomUUID(),
                UUID.randomUUID());
        List<UUID> eventIds = new java.util.ArrayList<>();
        PG.stop();
        try {
            for (UUID orderId : orderIds) {
                OrderCreatedEvent event = newOrderCreated(orderId, "cust-8f-pg");
                eventIds.add(event.eventId());
                produceOrderCreatedRaw(orderId, event);
            }

            // БД мёртва: bounded retry (2) исчерпан -> каждое событие в DLT
            await().atMost(60, TimeUnit.SECONDS).pollInterval(500, TimeUnit.MILLISECONDS)
                    .until(() -> dltCountForEventIds(eventIds) >= eventIds.size());
        } finally {
            PG.start();
        }
        Thread.sleep(2000); // Hikari-пул application'а переподключается

        // точечный replay: только НАШИ eventId (остальное DLT-содержимое
        // не трогаем — «безопасный replay по списку», см. RUNBOOK-8F)
        TestRestTemplate rest = new TestRestTemplate();
        Map<String, Object> body = Map.of("eventIds", eventIds.stream().map(UUID::toString).toList());
        ResponseEntity<Map> replayed = rest.exchange(
                baseUrl + "/internal/dlq/" + KafkaConstants.ORDERS_EVENTS_DLT + "/replay",
                HttpMethod.POST,
                new HttpEntity<>(body, jsonHeaders()),
                Map.class);
        assertThat(replayed.getStatusCode().value()).isEqualTo(200);
        assertThat(((Number) replayed.getBody().get("republished")).intValue())
                .as("все три записи reпубликованы")
                .isEqualTo(eventIds.size());

        // события обработаны ровно один раз (DLT append-only — записи в нём
        // остаются, поэтому expectDltClean=false)
        await().atMost(60, TimeUnit.SECONDS).pollInterval(500, TimeUnit.MILLISECONDS)
                .until(() -> ourCompletedCount(orderIds) >= orderIds.size());
        assertExactlyOncePerOrder(orderIds, false);

        // повторный replay тех же eventId: reпубликация происходит, но
        // business-эффект не дублируется (маркеры eventId гасят)
        ResponseEntity<Map> replayedAgain = rest.exchange(
                baseUrl + "/internal/dlq/" + KafkaConstants.ORDERS_EVENTS_DLT + "/replay",
                HttpMethod.POST,
                new HttpEntity<>(body, jsonHeaders()),
                Map.class);
        assertThat(replayedAgain.getStatusCode().value()).isEqualTo(200);
        Thread.sleep(2000); // даём дублям (если бы были) обработаться/упасть в DLT
        assertExactlyOncePerOrder(orderIds, false);
    }

    /**
     * 8F.6) Сводка восстановления: GET /internal/recovery отдаёт
     * процесс (startedAt/uptimeSeconds), размеры DLT; recovery-метрики
     * видны в actuator'е (mq.recovery.uptime.seconds / mq.recovery.starts).
     */
    @Test
    void recoverySummary_endpointAndMetrics() {
        TestRestTemplate rest = new TestRestTemplate();
        ResponseEntity<Map> summary =
                rest.getForEntity(baseUrl + "/internal/recovery", Map.class);
        assertThat(summary.getStatusCode().value()).isEqualTo(200);
        Map<String, Object> body = summary.getBody();
        assertThat(body.get("service")).isEqualTo("payment-service");
        assertThat(body.get("startedAt")).isInstanceOf(String.class);
        assertThat((Long) body.get("uptimeSeconds")).isGreaterThanOrEqualTo(0L);
        @SuppressWarnings("unchecked")
        Map<String, Object> dlq = (Map<String, Object>) body.get("dlq");
        assertThat(dlq).containsKey(KafkaConstants.ORDERS_EVENTS_DLT);

        // recovery-метрики в actuator'е
        ResponseEntity<Map> uptime =
                rest.getForEntity(baseUrl + "/actuator/metrics/mq.recovery.uptime.seconds", Map.class);
        assertThat(uptime.getStatusCode().value()).isEqualTo(200);
        ResponseEntity<Map> starts =
                rest.getForEntity(baseUrl + "/actuator/metrics/mq.recovery.starts", Map.class);
        assertThat(starts.getStatusCode().value()).isEqualTo(200);
    }

    // ============================ ХЕЛПЕРЫ ============================

    private static MessageListenerContainer containerFor(String group) {
        return listenerRegistry.getListenerContainers().stream()
                .filter(c -> group.equals(c.getGroupId()))
                .findFirst()
                .orElseThrow(() -> new AssertionError(
                        "listener container for group " + group + " not found"));
    }

    private static List<UUID> fiveOrders() {
        return List.of(UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(),
                UUID.randomUUID(), UUID.randomUUID());
    }

    /** «Ровно один раз» для набора заказов: 1 платёж, 1 маркер, 1 PaymentCompleted. */
    private static void assertExactlyOncePerOrder(List<UUID> orderIds) throws Exception {
        assertExactlyOncePerOrder(orderIds, true);
    }

    /**
     * @param expectDltClean ожидается ли пустой DLT для наших ключей (в
     *        replay-сценарии DLT append-only: исходные записи там остаются —
     *        false).
     */
    private static void assertExactlyOncePerOrder(List<UUID> orderIds, boolean expectDltClean)
            throws Exception {
        for (UUID orderId : orderIds) {
            assertThat(countRowsIn("paymentdb",
                            "SELECT count(*) FROM payments WHERE order_id = ?", orderId.toString()))
                    .as("заказ " + orderId + ": ровно один платёж").isEqualTo(1);
            assertThat(jdbcValueIn("paymentdb",
                            "SELECT status FROM payments WHERE order_id = ?", orderId.toString()))
                    .as("заказ " + orderId + ": платёж COMPLETED")
                    .isEqualTo("COMPLETED");
        }
        // маркеры: по одному на событие (по event_id = 1; дублей нет)
        for (UUID orderId : orderIds) {
            Integer markers = countRowsIn("paymentdb",
                    "SELECT count(*) FROM processed_order_events WHERE order_id = ?",
                    orderId.toString());
            assertThat(markers).as("заказ " + orderId + ": ровно один маркер eventId").isEqualTo(1);
        }
        for (UUID orderId : orderIds) {
            await().atMost(40, TimeUnit.SECONDS).pollInterval(500, TimeUnit.MILLISECONDS)
                    .until(() -> countTopicRecords(KafkaConstants.PAYMENTS_EVENTS_TOPIC,
                            orderId.toString(), KafkaConstants.EVENT_PAYMENT_COMPLETED) >= 1);
        }
        // стабилизация: «лишние» PaymentCompleted (если бы были) уже в топике
        Thread.sleep(2000);
        for (UUID orderId : orderIds) {
            assertThat(countTopicRecords(KafkaConstants.PAYMENTS_EVENTS_TOPIC,
                            orderId.toString(), KafkaConstants.EVENT_PAYMENT_COMPLETED))
                    .as("заказ " + orderId + ": ровно один PaymentCompleted").isEqualTo(1);
            if (expectDltClean) {
                assertThat(countTopicRecords(KafkaConstants.ORDERS_EVENTS_DLT,
                                orderId.toString(), null))
                        .as("заказ " + orderId + ": в DLT ничего не упало").isZero();
            }
        }
    }

    /** Сколько из eventId лежит в DLT (считаем по заголовку x-event-id? нет — по eventId в value). */
    private static int dltCountForEventIds(List<UUID> eventIds) {
        Map<String, Object> props = consumerProps();
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(KafkaConstants.ORDERS_EVENTS_DLT));
            long deadline = System.currentTimeMillis() + 30_000;
            Map<UUID, Integer> seen = new HashMap<>();
            while (System.currentTimeMillis() < deadline
                    && seen.values().stream().mapToInt(Integer::intValue).sum() < eventIds.size()) {
                ConsumerRecords<String, String> recs = consumer.poll(Duration.ofMillis(500));
                for (ConsumerRecord<String, String> r : recs) {
                    for (UUID eventId : eventIds) {
                        if (r.value() != null && r.value().contains(eventId.toString())) {
                            seen.merge(eventId, 1, Integer::sum);
                        }
                    }
                }
            }
            return seen.values().stream().mapToInt(Integer::intValue).sum();
        }
    }

    private static OrderCreatedEvent newOrderCreated(UUID orderId, String customer) {
        return OrderCreatedEvent.forOrder(orderId, customer, new BigDecimal("100.00"),
                "product-8f", 1, "corr-8f-" + orderId);
    }

    private static void produceOrderCreated(UUID orderId, String customer) throws Exception {
        produceOrderCreatedRaw(orderId, newOrderCreated(orderId, customer));
    }

    private static void produceOrderCreatedRaw(UUID orderId, OrderCreatedEvent event)
            throws Exception {
        ProducerRecord<String, String> rec = new ProducerRecord<>(
                KafkaConstants.ORDERS_EVENTS_TOPIC, orderId.toString(),
                MAPPER.writeValueAsString(event));
        rec.headers().add(KafkaConstants.EVENT_TYPE_HEADER,
                KafkaConstants.EVENT_ORDER_CREATED.getBytes(StandardCharsets.UTF_8));
        producer.send(rec).get(10, TimeUnit.SECONDS);
    }

    private static Map<String, Object> consumerProps() {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "it-8f-" + UUID.randomUUID());
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        return props;
    }

    /** Сколько из наших заказов уже COMPLETED (JDBC, точный подсчёт). */
    private static int ourCompletedCount(List<UUID> orderIds) {
        StringBuilder in = new StringBuilder();
        for (int i = 0; i < orderIds.size(); i++) {
            if (i > 0) {
                in.append(", ");
            }
            in.append("?");
        }
        try (Connection c = DriverManager.getConnection(jdbcUrl("paymentdb"),
                PG.getUsername(), PG.getPassword());
             PreparedStatement ps = c.prepareStatement(
                     "SELECT count(*) FROM payments WHERE status = 'COMPLETED' "
                             + "AND order_id IN (" + in + ")")) {
            for (int i = 0; i < orderIds.size(); i++) {
                ps.setObject(i + 1, orderIds.get(i));
            }
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getInt(1) : 0;
            }
        } catch (Exception e) {
            throw new AssertionError("Cannot query paymentdb", e);
        }
    }

    /**
     * Количество записей в топике с ключом key (и, опционально, типом из
     * заголовка x-event-type). Читаем «голым» consumer'ом с начала.
     */
    private static int countTopicRecords(String topic, String key, String type) {
        Map<String, Object> props = consumerProps();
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
                    if (!key.equals(r.key())) {
                        continue;
                    }
                    if (type != null && !type.equals(header(r, KafkaConstants.EVENT_TYPE_HEADER))) {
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
        return h == null ? "" : new String(h.value(), StandardCharsets.UTF_8);
    }

    private static Integer countRowsIn(String db, String sql, String uuidArg) {
        Object v = jdbcValueIn(db, sql, uuidArg);
        return v == null ? null : ((Number) v).intValue();
    }

    private static Object jdbcValueIn(String db, String sql, String uuidArg) {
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

    private static String jdbcUrl(String db) {
        return PG.getJdbcUrl().replace("/postgres", "/" + db);
    }

    private static HttpHeaders jsonHeaders() {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        return headers;
    }
}
