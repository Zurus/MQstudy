package com.example.mq.tasks;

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
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIf;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpMethod;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.web.client.RestTemplate;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Задача 30: idempotent producer + transactional outbox
 * (docs/learning-map.md, P11).
 *
 * <p>Сценарии:
 * <ol>
 *   <li><b>(a)</b> idempotent producer (enable.idempotence, acks=all,
 *       PID/sequence на брокере): N отправок с принудительным retry
 *       (reconnect-брокера посреди потока) — в топике ровно N уникальных
 *       записей (дублей нет) и порядок внутри партиции сохранён;</li>
 *   <li><b>(b)</b> transactional outbox: 2 события одного aggregate
 *       (OrderCreated + OrderCancelled) relay публикует ОДНОЙ
 *       Kafka-транзакцией — read_committed consumer видит их атомарно
 *       (оба или ничего);</li>
 *   <li><b>(c)</b> сбой внутри транзакции (fault MID_TRANSACTION):
 *       транзакция abort'ится — read_committed НЕ видит НИ ОДНОЙ записи
 *       группы (даже отправленной); relay повторяет всю группу —
 *       в итоге каждого события ровно по одному.</li>
 * </ol>
 *
 * <p>Поднято: order-service (ServiceApps, Kafka-режим, быстрый outbox) +
 * payment-service (тестовый контекст) + Kafka + Postgres (orderdb/paymentdb).
 *
 * <p>Замечание: сценарии (b)/(c) ожидают transactional outbox (задача 30) —
 * до её выполнения relay заглушка, тесты (b)/(c) падут с наводящими
 * сообщениями. Сценарий (a) проверяет механику KAFKA (idempotent producer)
 * и проходит без кода сервисов.
 */
@Disabled("Задача 30 Idempotent producer + transactional outbox: включите после выполнения (снять @Disabled — см. docs/learning-prompts.md)")
@Tag("task30")
@EnabledIf("com.example.mq.tasks.test.DockerCondition#isDockerAvailable")
@SpringBootTest(classes = PaymentApplication.class,
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class Task30Test {

    private static final String ORDERS_TOPIC = "orders.events";

    static final ServiceApps APPS = new ServiceApps();
    static ConfigurableApplicationContext ORDER_APP;
    static String orderBase;
    static final RestTemplate HTTP = new RestTemplate();

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry registry) {
        TestProps.db(registry, TaskContainers.pg("paymentdb", "test-postgres-init.sql"), "paymentdb");
        TestProps.kafka(registry, TaskContainers.kafka());
        // consumer-сторона transactional outbox: видеть только закоммиченные транзакции
        registry.add("app.mq.consumer.kafka.isolation-level", () -> "read_committed");
    }

    @BeforeAll
    static void startOrder() {
        TestPostgres pg = TaskContainers.pg("paymentdb", "test-postgres-init.sql");
        TestKafkaBroker kafka = TaskContainers.kafka();
        ORDER_APP = APPS.start(OrderApplication.class,
                TestProps.dbAndKafkaArgs(pg, "orderdb", kafka,
                        "--app.outbox.poll-interval=200",
                        "--app.outbox.backoff-base=3s",
                        "--app.outbox.max-retries=10",
                        "--app.mq.consumer.kafka.isolation-level=read_committed"));
        orderBase = ServiceApps.baseUrl(ORDER_APP);
    }

    @AfterAll
    static void tearDown() {
        APPS.close();
        TaskContainers.close();
    }

    // ==================== (a) idempotent producer: retry без дублей ====================

    @Test
    void a_idempotentProducer_retryNoDuplicates_orderPerPartition() throws Exception {
        TestKafkaBroker kafka = TaskContainers.kafka();
        String runId = UUID.randomUUID().toString().substring(0, 8);
        String topic = "task30a-idem-" + runId;
        try (Admin admin = KafkaOps.admin(kafka.bootstrapServers())) {
            admin.createTopics(List.of(new org.apache.kafka.clients.admin.NewTopic(topic, 1, (short) 1)))
                    .all().get(30, java.util.concurrent.TimeUnit.SECONDS);
        }

        int n = 20;
        try (KafkaProducer<String, String> p = idempotentProducer(kafka.bootstrapServers())) {
            for (int i = 0; i < n / 2; i++) {
                send(p, topic, i);
            }
            // принудительный retry producer'а: брокер на несколько секунд «падает»
            kafka.stop();
            try {
                for (int i = n / 2; i < n; i++) {
                    send(p, topic, i);
                }
            } finally {
                kafka.startBroker();
            }
        }
        kafka.awaitBrokerUp(Duration.ofSeconds(120));

        List<ConsumerRecord<String, String>> records = KafkaOps.readAllSettled(
                kafka.bootstrapServers(), topic, "task30a-count-" + runId, Duration.ofSeconds(60));
        assertThat(records)
                .as("idempotent producer: в топике ровно %d записей (дублей нет, потерь нет)", n)
                .hasSize(n);
        assertThat(records.stream().map(ConsumerRecord::value).distinct().count())
                .as("все записи уникальны: дедупликация по (PID, partition, sequence) на брокере")
                .isEqualTo(n);

        // порядок внутри партиции: sequence numbers строго возрастают
        List<ConsumerRecord<String, String>> ordered = KafkaOps.readAllSettled(
                kafka.bootstrapServers(), topic, "task30a-order-" + runId, Duration.ofSeconds(60));
        List<Long> seqs = ordered.stream()
                .map(r -> Long.parseLong(r.value().substring(r.value().indexOf("seq:") + 4)))
                .toList();
        for (int i = 1; i < seqs.size(); i++) {
            assertThat(seqs.get(i))
                    .as("порядок внутри партиции сохранён (запись %d)", i)
                    .isGreaterThan(seqs.get(i - 1));
        }
    }

    // ==================== (b) 2 события aggregate = 1 транзакция: атомарная видимость ====================

    @Test
    void b_twoEventsOneAggregate_visibleAtomically_onceEach() {
        TestKafkaBroker kafka = TaskContainers.kafka();
        pauseRelay();
        UUID orderId;
        try {
            orderId = createOrder("t30b-customer");
            cancelOrder(orderId);
        } finally {
            resumeRelay();
        }

        Wait.untilTrue(Duration.ofSeconds(90), Duration.ofSeconds(1),
                () -> "PROCESSED".equals(outboxStatus(orderId, "ORDER_CREATED"))
                        && "PROCESSED".equals(outboxStatus(orderId, "ORDER_CANCELLED")),
                "(b) оба события агрегата должны стать PROCESSED в outbox: relay (задача 30, "
                        + "transactional path) публикует батч одной Kafka-транзакцией. "
                        + "Факт: created=%s, cancelled=%s. Смотри логи order-service",
                outboxStatus(orderId, "ORDER_CREATED"), outboxStatus(orderId, "ORDER_CANCELLED"));

        Wait.untilTrue(Duration.ofSeconds(30), Duration.ofSeconds(500),
                () -> committedCount(kafka.bootstrapServers(), orderId, "OrderCreated") == 1,
                "(b) read_committed consumer должен увидеть OrderCreated (заказ %s) — "
                        + "факт: %d", orderId,
                committedCount(kafka.bootstrapServers(), orderId, "OrderCreated"));
        // атомарность: то, что ушло в ОДНОЙ транзакции, появилось атомарно
        Wait.untilTrue(Duration.ofSeconds(10), Duration.ofSeconds(200),
                () -> committedCount(kafka.bootstrapServers(), orderId, "OrderCancelled") == 1,
                "(b) атомарная видимость: OrderCancelled из той же транзакции уже должен "
                        + "быть виден (заказ %s) — факт: %d", orderId,
                committedCount(kafka.bootstrapServers(), orderId, "OrderCancelled"));
        assertThat(committedCount(kafka.bootstrapServers(), orderId, "OrderCreated"))
                .as("(b) ровно 1 OrderCreated (без дублей), заказ %s", orderId).isEqualTo(1);
        assertThat(committedCount(kafka.bootstrapServers(), orderId, "OrderCancelled"))
                .as("(b) ровно 1 OrderCancelled, заказ %s", orderId).isEqualTo(1);
    }

    // ==================== (c) сбой внутри транзакции: abort -> retry -> ровно по одному ====================

    @Test
    void c_midTransactionFault_groupAborted_invisibleThenRetried_exactlyOnce() {
        TestKafkaBroker kafka = TaskContainers.kafka();
        armFault("mid-transaction");
        pauseRelay();
        UUID orderId;
        try {
            orderId = createOrder("t30c-customer");
            cancelOrder(orderId);
        } finally {
            resumeRelay();
        }
        try {
            // 1-я попытка relay: транзакция abort'нута (retry_count++); backoff 3с даёт
            // устойчивое окно, в котором «второго прохода» ещё нет
            Wait.untilTrue(Duration.ofSeconds(60), Duration.ofSeconds(500),
                    () -> outboxRetryCount(orderId, "ORDER_CREATED") >= 1,
                    "(c) после sbya MID_TRANSACTION outbox-запись должна получить retry_count>=1 "
                            + "(заказ %s) — факт: %d", orderId,
                    outboxRetryCount(orderId, "ORDER_CREATED"));
            // abort: read_committed НЕ видит НИ ОДНОЙ записи группы
            assertThat(committedCount(kafka.bootstrapServers(), orderId, "OrderCreated"))
                    .as("(c) abort: ни одной записи группы не видно (read_committed), заказ %s",
                            orderId)
                    .isZero();
            assertThat(committedCount(kafka.bootstrapServers(), orderId, "OrderCancelled"))
                    .as("(c) abort: OrderCancelled тоже невидим (все или ничего), заказ %s",
                            orderId)
                    .isZero();

            // retry: relay повторяет ВСЮ группу -> каждое событие ровно один раз
            Wait.untilTrue(Duration.ofSeconds(90), Duration.ofSeconds(1),
                    () -> "PROCESSED".equals(outboxStatus(orderId, "ORDER_CREATED"))
                            && "PROCESSED".equals(outboxStatus(orderId, "ORDER_CANCELLED")),
                    "(c) после retry оба события должны стать PROCESSED (заказ %s) — факт: %s/%s",
                    orderId, outboxStatus(orderId, "ORDER_CREATED"),
                    outboxStatus(orderId, "ORDER_CANCELLED"));
            Wait.untilTrue(Duration.ofSeconds(30), Duration.ofSeconds(500),
                    () -> committedCount(kafka.bootstrapServers(), orderId, "OrderCreated") == 1
                            && committedCount(kafka.bootstrapServers(), orderId, "OrderCancelled") == 1,
                    "(c) после retry ровно по одному событию (abort не оставил хвостов), заказ %s",
                    orderId);
            assertThat(committedCount(kafka.bootstrapServers(), orderId, "OrderCreated"))
                    .as("(c) ровно 1 OrderCreated после retry, заказ %s", orderId).isEqualTo(1);
            assertThat(committedCount(kafka.bootstrapServers(), orderId, "OrderCancelled"))
                    .as("(c) ровно 1 OrderCancelled после retry, заказ %s", orderId).isEqualTo(1);
        } finally {
            disarmFault("mid-transaction");
        }
    }

    // ============================ ХЕЛПЕРЫ: REST (вход) ============================

    private UUID createOrder(String customerId) {
        Map<String, Object> payload = Map.of("customerId", customerId + "-" + UUID.randomUUID(),
                "amount", new BigDecimal("100.00"), "productId", "product-1", "quantity", 1);
        ResponseEntity<Map> created = HTTP.exchange(orderBase + "/api/orders",
                HttpMethod.POST, new HttpEntity<>(payload, null), Map.class);
        assertThat(created.getStatusCode().value())
                .as("POST /api/orders: 201 (получено: %s, тело: %s)",
                        created.getStatusCode().value(), created.getBody())
                .isEqualTo(201);
        return UUID.fromString(String.valueOf(created.getBody().get("id")));
    }

    private void cancelOrder(UUID orderId) {
        ResponseEntity<Map> cancelled = HTTP.exchange(
                orderBase + "/api/orders/" + orderId + "/cancel", HttpMethod.POST, null, Map.class);
        assertThat(cancelled.getStatusCode().value())
                .as("отмена CREATED-заказа: 2xx (получено: %s, тело: %s)",
                        cancelled.getStatusCode().value(), cancelled.getBody())
                .isLessThan(300);
    }

    private void pauseRelay() {
        assert204(HTTP.exchange(orderBase + "/internal/outbox/relay/pause",
                HttpMethod.POST, null, Void.class).getStatusCode().value());
    }

    private void resumeRelay() {
        assert204(HTTP.exchange(orderBase + "/internal/outbox/relay/pause",
                HttpMethod.DELETE, null, Void.class).getStatusCode().value());
    }

    private void armFault(String point) {
        assert204(HTTP.exchange(orderBase + "/internal/outbox/fault/" + point,
                HttpMethod.POST, null, Void.class).getStatusCode().value());
    }

    private void disarmFault(String point) {
        HTTP.exchange(orderBase + "/internal/outbox/fault/" + point,
                HttpMethod.DELETE, null, Void.class);
    }

    private static void assert204(int status) {
        assertThat(status).as("fault/pause endpoint: 204 (получено: %d)", status).isEqualTo(204);
    }

    // ============================ ХЕЛПЕРЫ: outbox (SQL) ============================

    private String outboxStatus(UUID orderId, String eventType) {
        TestPostgres pg = TaskContainers.pg("paymentdb", "test-postgres-init.sql");
        return (String) Sql.one(pg.jdbcUrlFor("orderdb"), pg.username(), pg.password(),
                "SELECT status FROM outbox WHERE aggregate_id = ? AND event_type = ?",
                orderId, eventType);
    }

    private int outboxRetryCount(UUID orderId, String eventType) {
        TestPostgres pg = TaskContainers.pg("paymentdb", "test-postgres-init.sql");
        Object v = Sql.one(pg.jdbcUrlFor("orderdb"), pg.username(), pg.password(),
                "SELECT retry_count FROM outbox WHERE aggregate_id = ? AND event_type = ?",
                orderId, eventType);
        return v == null ? -1 : ((Number) v).intValue();
    }

    // ============================ ХЕЛПЕРЫ: Kafka (read_committed) ============================

    /**
     * Сколько записей с key=orderId и eventType в value видно
     * READ_COMMITTED consumer'у (транзакционные — только после commit).
     */
    private static int committedCount(String bootstrap, UUID orderId, String eventType) {
        long total = endOffset(bootstrap, ORDERS_TOPIC);
        int count = 0;
        try (KafkaConsumer<String, String> consumer = readCommittedConsumer(bootstrap,
                "task30-rc-" + UUID.randomUUID())) {
            consumer.subscribe(List.of(ORDERS_TOPIC));
            long seen = 0;
            long deadline = System.currentTimeMillis() + 15_000;
            while (seen < total && System.currentTimeMillis() < deadline) {
                ConsumerRecords<String, String> batch = consumer.poll(Duration.ofMillis(500));
                for (ConsumerRecord<String, String> r : batch) {
                    if (orderId.toString().equals(r.key()) && r.value().contains(eventType)) {
                        count++;
                    }
                }
                seen += batch.count();
            }
        }
        return count;
    }

    /** Сумма end-offset'ов топика (0, если топика нет). */
    private static long endOffset(String bootstrap, String topic) {
        try (Admin admin = KafkaOps.admin(bootstrap)) {
            if (!admin.listTopics().names().get(10, java.util.concurrent.TimeUnit.SECONDS).contains(topic)) {
                return 0;
            }
            Map<TopicPartition, Long> end = KafkaOps.endOffsets(admin, topic);
            return end.values().stream().mapToLong(Long::longValue).sum();
        } catch (Exception e) {
            throw new AssertionError("Cannot read end offsets of " + topic, e);
        }
    }

    private static KafkaConsumer<String, String> readCommittedConsumer(String bootstrap, String group) {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, group);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        // транзакционный outbox: видеть ТОЛЬКО записи закоммиченных транзакций
        props.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        return new KafkaConsumer<>(props);
    }

    /** Idempotent producer: enable.idempotence (задача 30), acks=all. */
    private static KafkaProducer<String, String> idempotentProducer(String bootstrap) {
        Map<String, Object> cfg = new HashMap<>();
        cfg.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        cfg.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        cfg.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        cfg.put(ProducerConfig.ACKS_CONFIG, "all");
        cfg.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        cfg.put(ProducerConfig.RETRIES_CONFIG, 100);
        return new KafkaProducer<>(cfg);
    }

    private static void send(KafkaProducer<String, String> p, String topic, int seq) {
        try {
            p.send(new org.apache.kafka.clients.producer.ProducerRecord<>(
                    topic, "key-" + seq, "seq:" + seq)).get(30, java.util.concurrent.TimeUnit.SECONDS);
        } catch (Exception e) {
            // retry (в т.ч. после restart-брокера) — обязан дойти
            throw new IllegalStateException(
                    "idempotent producer не доставил запись seq=" + seq, e);
        }
    }
}
