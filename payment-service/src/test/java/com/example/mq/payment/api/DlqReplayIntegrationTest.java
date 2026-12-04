package com.example.mq.payment.api;

import com.example.mq.common.KafkaConstants;
import com.example.mq.common.OrderCreatedEvent;
import com.example.mq.payment.PaymentApplication;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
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
import org.springframework.web.client.RestTemplate;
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
 * E2E-тест этапа 8C (poison messages, DLQ, безопасный replay):
 * реальный payment-service (Testcontainers PostgreSQL + Kafka), реальный
 * consumer, реальные DLT-топики.
 *
 * <ul>
 *   <li>invalid JSON (poison) — в DLQ (INVALID_JSON) и НЕ блокирует
 *       последующие события той же партиции (ту же key!): valid-событие
 *       за poison'ом всё равно обработано;</li>
 *   <li>unknown eventType — в DLQ (UNKNOWN_EVENT_TYPE), поток продолжается;</li>
 *   <li>transient-сбой (шлюз down) -> bounded retry -> DLQ
 *       (RETRY_EXHAUSTED): после устранения причины replay из DLQ
 *       обрабатывает событие РОВНО ОДИН раз; повторный replay того же
 *       eventId дублей не создаёт (идемпотентность eventId, этапы 6/8B:
 *       один платёж, один PaymentCompleted, один маркер);</li>
 *   <li>метрики отражают DLQ: dlq.events, dlq.size, error rate,
 *       replay-счётчики (GET /internal/dlq/metrics).</li>
 * </ul>
 *
 * <p>Без Docker-демона класс пропускается (DockerCondition).
 */
@EnabledIf("com.example.mq.payment.test.DockerCondition#isDockerAvailable")
class DlqReplayIntegrationTest {

    static final PostgreSQLContainer<?> PG =
            new PostgreSQLContainer<>("postgres:16-alpine").withDatabaseName("paymentdb");

    static final KafkaContainer KAFKA = new KafkaContainer(
            DockerImageName.parse("apache/kafka:3.7.0"));

    static ConfigurableApplicationContext app;
    static RestTemplate rest;
    static Producer<String, String> producer;

    static final ObjectMapper MAPPER = new ObjectMapper()
            .findAndRegisterModules()
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);

    static final String DLT = KafkaConstants.ORDERS_EVENTS_DLT;

    static {
        if (DockerClientFactory.instance().isDockerAvailable()) {
            PG.start();
            KAFKA.start();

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
                            // быстрый bounded retry: DLT-ветка не замедляет тест
                            "--app.mq.retry.backoff-base=100ms",
                            "--app.mq.retry.max-retries=2",
                            "--logging.level.root=WARN");

            int port = app.getEnvironment().getProperty("local.server.port", Integer.class);
            rest = new RestTemplate();

            Map<String, Object> props = new HashMap<>();
            props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
            props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
            props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
            props.put(ProducerConfig.ACKS_CONFIG, "all");
            producer = new KafkaProducer<>(props);
        }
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
     * 8C.1) Poison (invalid JSON) НЕ блокирует поток: запись с битым телом
     * попадает в DLQ (INVALID_JSON, ack ПОСЛЕ подтверждения DLQ), а
     * valid-событие, отправленное ЗА НЕЙ С ТОЙ ЖЕ key (тот же партиция!),
     * обрабатывается — head-of-line blocking отсутствует.
     */
    @Test
    void invalidJsonPoison_goesToDlt_andDoesNotBlockSamePartition() throws Exception {
        String key = UUID.randomUUID().toString();

        // 1) poison: тип OrderCreated, тело — не JSON. Повторять parse
        // бессмысленно -> сразу DLQ
        produce(KafkaConstants.ORDERS_EVENTS_TOPIC, key,
                KafkaConstants.EVENT_ORDER_CREATED, "{this is not json");

        // 2) valid-событие ЗА poison'ом, та же key => та же партиция.
        // Если consumer застрял на poison'е (без ack), этого платежа не будет.
        OrderCreatedEvent created = OrderCreatedEvent.forOrder(
                UUID.fromString(key), "cust-8c", new BigDecimal("90.00"),
                "product-1", 1, "corr-8c-poison");
        produce(KafkaConstants.ORDERS_EVENTS_TOPIC, key,
                KafkaConstants.EVENT_ORDER_CREATED, MAPPER.writeValueAsString(created));

        // поток жив: платёж создан и COMPLETED
        await().atMost(40, TimeUnit.SECONDS).pollInterval(300, TimeUnit.MILLISECONDS)
                .until(() -> "COMPLETED".equals(jdbcValueIn("paymentdb",
                        "SELECT status FROM payments WHERE order_id = ?", key)));

        // poison в DLQ с причиной INVALID_JSON
        JsonNode dlq = dlqRecord(key, "INVALID_JSON");
        assertThat(dlq.path("reason").asText()).startsWith("INVALID_JSON:");
        assertThat(dlq.path("sourceTopic").asText()).isEqualTo(KafkaConstants.ORDERS_EVENTS_TOPIC);

        // метрики: dlq.events >= 1, dlq.size >= 1, error rate > 0
        JsonNode m = dlqMetrics();
        JsonNode t = m.path("dlq").path(DLT);
        assertThat(t.path("events").asLong()).isGreaterThanOrEqualTo(1);
        assertThat(t.path("size").asLong()).isGreaterThanOrEqualTo(1);
        assertThat(t.path("errorRate").asDouble()).isGreaterThan(0);
    }

    /**
     * 8C.2) Unknown eventType (producer публикует тип, которого нет в
     * общем словаре): consumer не молча выбрасывает — запись в DLQ
     * (UNKNOWN_EVENT_TYPE), последующие события обрабатываются.
     */
    @Test
    void unknownEventType_goesToDlt_andFlowContinues() throws Exception {
        String key = UUID.randomUUID().toString();

        produce(KafkaConstants.ORDERS_EVENTS_TOPIC, key, "BrandNewEvent",
                "{\"anything\":true}");

        // valid-событие за неизвестным типом: обработано (поток не встал)
        OrderCreatedEvent created = OrderCreatedEvent.forOrder(
                UUID.fromString(key), "cust-8c", new BigDecimal("80.00"),
                "product-1", 1, "corr-8c-unknown");
        produce(KafkaConstants.ORDERS_EVENTS_TOPIC, key,
                KafkaConstants.EVENT_ORDER_CREATED, MAPPER.writeValueAsString(created));

        await().atMost(40, TimeUnit.SECONDS).pollInterval(300, TimeUnit.MILLISECONDS)
                .until(() -> "COMPLETED".equals(jdbcValueIn("paymentdb",
                        "SELECT status FROM payments WHERE order_id = ?", key)));

        JsonNode dlq = dlqRecord(key, "UNKNOWN_EVENT_TYPE");
        assertThat(dlq.path("reason").asText()).startsWith("UNKNOWN_EVENT_TYPE:");
        assertThat(dlq.path("eventType").asText()).isEqualTo("BrandNewEvent");
    }

    /**
     * 8C.3) Replay из DLQ безопасен:
     * <ol>
     *   <li>шлюз down -> OrderCreated переживает bounded retry и падает
     *       в DLQ (RETRY_EXHAUSTED); платёжной транзакции нет (откат
     *       целиком — ни платежа, ни маркера);</li>
     *   <li>шлюз снова жив; replay ТОЙ ЗАПИСИ из DLQ -> событие
     *       обрабатывается ровно один раз: один платёж COMPLETED,
     *       один PaymentCompleted, один маркер eventId;</li>
     *   <li>повторный replay того же eventId (двойной вызов оператором)
     *       -> dублей нет: те же один/один/один (идемпотентность по
     *       eventId, этапы 6/8B);</li>
     *   <li>запись остаётся в DLQ (Kafka append-only — replay не удаляет):
     *       размер DLQ не меняется, метрики replay-операций растут.</li>
     * </ol>
     */
    @Test
    void replayFromDlt_processedOnce_secondReplayCreatesNoDuplicates() throws Exception {
        String key = UUID.randomUUID().toString();
        OrderCreatedEvent created = OrderCreatedEvent.forOrder(
                UUID.fromString(key), "cust-8c", new BigDecimal("120.00"),
                "product-1", 1, "corr-8c-replay");
        String eventId = created.eventId().toString();

        // шаг 1: шлюз down — событие уйдёт в DLQ после bounded retry
        simulator("/internal/simulator/fail-all", HttpMethod.POST);
        try {
            produce(KafkaConstants.ORDERS_EVENTS_TOPIC, key,
                    KafkaConstants.EVENT_ORDER_CREATED, MAPPER.writeValueAsString(created));
        } finally {
            simulator("/internal/simulator/fail-all", HttpMethod.DELETE);
        }

        // DLQ: запись RETRY_EXHAUSTED с нашим eventId
        JsonNode dlq = dlqRecord(key, "RETRY_EXHAUSTED");
        assertThat(dlq.path("eventId").asText()).isEqualTo(eventId);

        // транзакция откатилась целиком: платежа (даже PENDING) нет
        assertThat(jdbcValueIn("paymentdb",
                "SELECT status FROM payments WHERE order_id = ?", key)).isNull();

        long dltSizeBefore = dlqMetrics().path("dlq").path(DLT).path("size").asLong();
        long replayOpsBefore = dlqMetrics().path("replay").path("operations").asLong();

        // шаг 2: replay ТОЙ ЗАПИСИ из DLQ (точечно, по eventId)
        replay(List.of(eventId));

        // событие обработалось: платёж COMPLETED
        await().atMost(40, TimeUnit.SECONDS).pollInterval(300, TimeUnit.MILLISECONDS)
                .until(() -> "COMPLETED".equals(jdbcValueIn("paymentdb",
                        "SELECT status FROM payments WHERE order_id = ?", key)));

        // шаг 3: повторный replay того же eventId — дублей быть не должно
        replay(List.of(eventId));
        Thread.sleep(5000); // стабилизация: если бы дубль обработался — он уже здесь

        // ровно ОДИН платёж, ОДИН маркер eventId, ОДИН PaymentCompleted
        assertThat(countRowsIn("paymentdb",
                "SELECT count(*) FROM payments WHERE order_id = ?", key))
                .as("ровно один платёж после двух replay'ов").isEqualTo(1);
        assertThat(countRowsIn("paymentdb",
                "SELECT count(*) FROM processed_order_events WHERE event_id = ?", eventId))
                .as("ровно один маркер eventId").isEqualTo(1);
        await().atMost(20, TimeUnit.SECONDS).pollInterval(300, TimeUnit.MILLISECONDS)
                .until(() -> countTopicRecords(KafkaConstants.PAYMENTS_EVENTS_TOPIC,
                        key, KafkaConstants.EVENT_PAYMENT_COMPLETED) >= 1);
        Thread.sleep(3000);
        assertThat(countTopicRecords(KafkaConstants.PAYMENTS_EVENTS_TOPIC,
                key, KafkaConstants.EVENT_PAYMENT_COMPLETED))
                .as("ровно один PaymentCompleted (saga не получает дубль)").isEqualTo(1);

        // шаг 4: запись осталась в DLQ (replay не удаляет), replay-метрики
        // отразили ДВЕ операции / ДВЕ сообщения
        JsonNode m = dlqMetrics();
        assertThat(m.path("dlq").path(DLT).path("size").asLong())
                .as("запись осталась в DLQ (append-only)")
                .isGreaterThanOrEqualTo(dltSizeBefore);
        assertThat(m.path("replay").path("operations").asLong())
                .isGreaterThanOrEqualTo(replayOpsBefore + 2);
        assertThat(m.path("replay").path("messages").asLong()).isGreaterThanOrEqualTo(2);
    }

    // ============================ ХЕЛПЕРЫ ============================

    /** Публикация записи с заголовком x-event-type (как делает order-service). */
    private static void produce(String topic, String key, String type, String value) throws Exception {
        ProducerRecord<String, String> rec = new ProducerRecord<>(topic, key, value);
        rec.headers().add(KafkaConstants.EVENT_TYPE_HEADER,
                type.getBytes(StandardCharsets.UTF_8));
        producer.send(rec).get(10, TimeUnit.SECONDS);
    }

    /**
     * Ждём в DLQ запись с заданной key и reasonCode и возвращаем её
     * (REST GET /internal/dlq/{dltTopic} — «внутренности» DlqReplayer).
     */
    private JsonNode dlqRecord(String key, String reasonCode) {
        return await().atMost(40, TimeUnit.SECONDS).pollInterval(500, TimeUnit.MILLISECONDS)
                .until(() -> {
                    JsonNode records = rest.getForObject("/internal/dlq/" + DLT, JsonNode.class)
                            .path("records");
                    for (JsonNode r : records) {
                        if (key.equals(r.path("key").asText())
                                && reasonCode.equals(r.path("reasonCode").asText())) {
                            return r;
                        }
                    }
                    return null;
                }, java.util.Objects::nonNull);
    }

    private JsonNode dlqMetrics() {
        return rest.getForObject("/internal/dlq/metrics", JsonNode.class);
    }

    private void replay(List<String> eventIds) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        ResponseEntity<JsonNode> resp = rest.exchange(
                "/internal/dlq/" + DLT + "/replay", HttpMethod.POST,
                new HttpEntity<>(MAPPER.valueToTree(Map.of("eventIds", eventIds)), headers),
                JsonNode.class);
        assertThat(resp.getStatusCode().value()).isEqualTo(200);
        assertThat(resp.getBody().path("republished").asInt())
                .as("replay перепубликовал запрошенную запись")
                .isEqualTo(eventIds.size());
        assertThat(resp.getBody().path("failed")).isEmpty();
    }

    private void simulator(String path, HttpMethod method) {
        ResponseEntity<Void> resp = rest.exchange(path, method, null, Void.class);
        assertThat(resp.getStatusCode().value()).isEqualTo(204);
    }

    /**
     * Количество записей в топике с ключом key и типом из заголовка
     * x-event-type («голый» consumer с начала — топик в тесте маленький).
     */
    private static int countTopicRecords(String topic, String key, String type) {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "it-dlq-count-" + UUID.randomUUID());
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(topic));
            int count = 0;
            int emptyPolls = 0;
            long deadline = System.currentTimeMillis() + 20_000;
            while (System.currentTimeMillis() < deadline && emptyPolls < 3) {
                org.apache.kafka.clients.consumer.ConsumerRecords<String, String> recs =
                        consumer.poll(Duration.ofMillis(500));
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
}
