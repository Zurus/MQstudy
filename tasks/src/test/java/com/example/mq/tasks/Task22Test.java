package com.example.mq.tasks;

import com.example.mq.common.dlq.DlqReasons;
import com.example.mq.common.KafkaConstants;
import com.example.mq.payment.PaymentApplication;
import com.example.mq.tasks.test.KafkaOps;
import com.example.mq.tasks.test.Sql;
import com.example.mq.tasks.test.TaskContainers;
import com.example.mq.tasks.test.TestKafkaBroker;
import com.example.mq.tasks.test.TestPostgres;
import com.example.mq.tasks.test.TestProps;
import com.example.mq.tasks.test.Wait;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIf;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import java.time.Duration;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Задача 22 EventVersioning (docs/learning-map.md): версии схем событий —
 * backward compatibility через EventContracts + JSON Schema.
 *
 * <p>Проверки — НАПРЯМУЮ (payment-service поднят в тестовой JVM,
 * Kafka + Postgres Testcontainers; REST не нужен — входом служит запись
 * «голого» producer'а в orders.events, как в задачах 15-16):
 * <ul>
 *   <li>OrderCreated v1/v2/v3/v4 (старые версии — ручной JSON конверта) →
 *       все обработаны: 4 платёжа COMPLETED (backward compat: consumer
 *       принимает диапазон [oldestVersion, currentVersion]);</li>
 *   <li>несовместимое тело (смена типа поля: amount строкой вместо числа) →
 *       DLT orders.events.dlt с причиной SCHEMA_VIOLATION (JSON Schema
 *       {@code contract/schemas/OrderCreated-v4.json} — amount: number;
 *       без реестра схем Jackson сам «починил бы» строку → платёж
 *       появился бы и DLT-записи не было);</li>
 *   <li>версия вне [oldest, current] (v5) → DLT с причиной
 *       UNSUPPORTED_EVENT_VERSION (EventContracts: OrderCreated [1, 4]);</li>
 *   <li>задача 22 НЕ ломает базовый pipeline задачи 14: дубль eventId →
 *       ровно один платёж.</li>
 * </ul>
 *
 * <p>Поднято: payment-service (@SpringBootTest, Kafka-режим) — consumer
 * orders.events, group payments-group.
 */
@Disabled("Задача 22 EventVersioning: включите после выполнения (снять @Disabled — см. docs/learning-prompts.md)")
@Tag("task22")
@EnabledIf("com.example.mq.tasks.test.DockerCondition#isDockerAvailable")
@SpringBootTest(classes = PaymentApplication.class,
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class Task22Test {

    private static final ObjectMapper MAPPER = new ObjectMapper()
            .findAndRegisterModules()
            .disable(com.fasterxml.jackson.databind.SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry registry) {
        TestProps.db(registry, TaskContainers.pg("paymentdb", "test-postgres-init.sql"), "paymentdb");
        TestProps.kafka(registry, TaskContainers.kafka());
    }

    @Autowired
    private KafkaListenerEndpointRegistry registry; // listener payment-service (тестовый контекст)

    @AfterAll
    static void tearDown() {
        TaskContainers.close();
    }

    @Test
    void allSupportedVersions_processed_backwardCompatible() {
        TestKafkaBroker kafka = TaskContainers.kafka();
        TestPostgres pg = TaskContainers.pg("paymentdb", "test-postgres-init.sql");
        String bootstrap = kafka.bootstrapServers();

        // listener в рабочем состоянии: если студент ещё не включил
        // @KafkaListener (задача 10), тест сразу упадёт с наводкой
        assertThat(listenerRunning(registry))
                .as("listener payment-service (group %s) должен работать: "
                        + "@KafkaListener на orders.events — задача 10",
                        KafkaConstants.PAYMENTS_CONSUMER_GROUP)
                .isTrue();

        UUID v1 = UUID.randomUUID();
        UUID v2 = UUID.randomUUID();
        UUID v3 = UUID.randomUUID();
        UUID v4 = UUID.randomUUID();
        try (Producer<String, String> producer = producer(bootstrap)) {
            KafkaOps.send(producer, KafkaConstants.ORDERS_EVENTS_TOPIC, v1.toString(),
                    orderCreatedEnvelope("t22-1", "11.11", v1, 1),
                    Map.of(KafkaConstants.EVENT_TYPE_HEADER, KafkaConstants.EVENT_ORDER_CREATED));
            KafkaOps.send(producer, KafkaConstants.ORDERS_EVENTS_TOPIC, v2.toString(),
                    orderCreatedEnvelope("t22-2", "22.22", v2, 2),
                    Map.of(KafkaConstants.EVENT_TYPE_HEADER, KafkaConstants.EVENT_ORDER_CREATED));
            KafkaOps.send(producer, KafkaConstants.ORDERS_EVENTS_TOPIC, v3.toString(),
                    orderCreatedEnvelope("t22-3", "33.33", v3, 3),
                    Map.of(KafkaConstants.EVENT_TYPE_HEADER, KafkaConstants.EVENT_ORDER_CREATED));
            KafkaOps.send(producer, KafkaConstants.ORDERS_EVENTS_TOPIC, v4.toString(),
                    orderCreatedEnvelope("t22-4", "44.44", v4, 4),
                    Map.of(KafkaConstants.EVENT_TYPE_HEADER, KafkaConstants.EVENT_ORDER_CREATED));
        }

        Wait.untilTrue(Duration.ofSeconds(60), Duration.ofSeconds(1),
                () -> completedFor(v1, pg) && completedFor(v2, pg)
                        && completedFor(v3, pg) && completedFor(v4, pg),
                "не все версии OrderCreated обработаны (v1=%s, v2=%s, v3=%s, v4=%s): "
                        + "payment-service должен принимать OrderCreated из диапазона "
                        + "[oldestVersion, currentVersion] = [1, 4] (задача 22: "
                        + "EventSchemaRegistry — загрузка contract/schemas/*.json + "
                        + "processVersioned в KafkaConsumerPipeline; EventContracts и "
                        + "EventEnvelopeCodec — контракт, оставлен) — смотри логи "
                        + "payment-service: запись должна дойти до бизнес-обработчика, "
                        + "а не уйти в DLT",
                        paymentStatus(pg, v1), paymentStatus(pg, v2),
                        paymentStatus(pg, v3), paymentStatus(pg, v4));
    }

    @Test
    void incompatibleBody_goesToDlt_schemaViolation() {
        TestKafkaBroker kafka = TaskContainers.kafka();
        TestPostgres pg = TaskContainers.pg("paymentdb", "test-postgres-init.sql");
        String bootstrap = kafka.bootstrapServers();

        UUID orderId = UUID.randomUUID();
        try (Producer<String, String> producer = producer(bootstrap)) {
            KafkaOps.send(producer, KafkaConstants.ORDERS_EVENTS_TOPIC, orderId.toString(),
                    orderCreatedEnvelopeBrokenAmount("t22-5", orderId, 4),
                    Map.of(KafkaConstants.EVENT_TYPE_HEADER, KafkaConstants.EVENT_ORDER_CREATED));
        }

        try (KafkaConsumer<String, String> dlt = KafkaOps.consumer(
                bootstrap, "task22-dlt-" + UUID.randomUUID())) {
            ConsumerRecord<String, String> dead = KafkaOps.awaitRecord(dlt,
                    KafkaConstants.ORDERS_EVENTS_DLT, Duration.ofSeconds(60),
                    r -> orderId.toString().equals(r.key()));
            assertThat(dead)
                    .as("несовместимое тело OrderCreated (amount строкой, a не числом) "
                            + "должно уйти в DLT orders.events.dlt (задача 22: валидация "
                            + "payload по JSON Schema — contract/schemas/OrderCreated-v4.json, "
                            + "amount: number; без реализации реестра схем Jackson сам "
                            + "приведёт строку к числу и платёж будет создан). "
                            + "Если DLT-записи нет — смотри logs payment-service: "
                            + "запись либо обработана (плохо), либо потеряна (еще хуже)",
                            orderId)
                    .isNotNull();
            assertThat(KafkaOps.header(dead, KafkaConstants.DL_REASON_HEADER))
                    .as("причина в DLT должна быть %s (факт: %s)",
                            DlqReasons.SCHEMA_VIOLATION,
                            KafkaOps.header(dead, KafkaConstants.DL_REASON_HEADER))
                    .isEqualTo(DlqReasons.SCHEMA_VIOLATION);
        }
        assertThat(paymentCount(pg, orderId))
                .as("заказ %s: платёж по несовместимому телу не создан (запись в DLT, "
                        + "бизнес не запускался)", orderId)
                .isZero();
    }

    @Test
    void unsupportedVersion_goesToDlt() {
        TestKafkaBroker kafka = TaskContainers.kafka();
        TestPostgres pg = TaskContainers.pg("paymentdb", "test-postgres-init.sql");
        String bootstrap = kafka.bootstrapServers();

        UUID orderId = UUID.randomUUID();
        try (Producer<String, String> producer = producer(bootstrap)) {
            KafkaOps.send(producer, KafkaConstants.ORDERS_EVENTS_TOPIC, orderId.toString(),
                    orderCreatedEnvelope("t22-6", "66.66", orderId, 5),
                    Map.of(KafkaConstants.EVENT_TYPE_HEADER, KafkaConstants.EVENT_ORDER_CREATED));
        }

        try (KafkaConsumer<String, String> dlt = KafkaOps.consumer(
                bootstrap, "task22-dlt2-" + UUID.randomUUID())) {
            ConsumerRecord<String, String> dead = KafkaOps.awaitRecord(dlt,
                    KafkaConstants.ORDERS_EVENTS_DLT, Duration.ofSeconds(60),
                    r -> orderId.toString().equals(r.key()));
            assertThat(dead)
                    .as("OrderCreated v5 (вне диапазона EventContracts: [1, 4]) должен "
                            + "уйти в DLT (задача 22: проверка версии по EventContracts — "
                            + "вне [oldestVersion, currentVersion]) — смотри логи "
                            + "payment-service", orderId)
                    .isNotNull();
            assertThat(KafkaOps.header(dead, KafkaConstants.DL_REASON_HEADER))
                    .as("причина в DLT должна быть %s (факт: %s)",
                            DlqReasons.UNSUPPORTED_EVENT_VERSION,
                            KafkaOps.header(dead, KafkaConstants.DL_REASON_HEADER))
                    .isEqualTo(DlqReasons.UNSUPPORTED_EVENT_VERSION);
        }
        assertThat(paymentCount(pg, orderId))
                .as("заказ %s: платёж по неподдерживаемой версии не создан (запись в DLT)",
                        orderId)
                .isZero();
    }

    @Test
    void duplicateEventId_stillProcessedOnce_idempotencyKept() {
        TestKafkaBroker kafka = TaskContainers.kafka();
        TestPostgres pg = TaskContainers.pg("paymentdb", "test-postgres-init.sql");
        String bootstrap = kafka.bootstrapServers();

        UUID orderId = UUID.randomUUID();
        UUID eventId = UUID.randomUUID();
        String body = envelopeWithEventId(orderCreatedEnvelope("t22-7", "77.77", orderId, 4),
                eventId);
        try (Producer<String, String> producer = producer(bootstrap)) {
            KafkaOps.send(producer, KafkaConstants.ORDERS_EVENTS_TOPIC, orderId.toString(),
                    body,
                    Map.of(KafkaConstants.EVENT_TYPE_HEADER, KafkaConstants.EVENT_ORDER_CREATED));
            // дубль той же записи (тот же eventId): идемпотентность по eventId
            KafkaOps.send(producer, KafkaConstants.ORDERS_EVENTS_TOPIC, orderId.toString(),
                    body,
                    Map.of(KafkaConstants.EVENT_TYPE_HEADER, KafkaConstants.EVENT_ORDER_CREATED));
        }

        Wait.untilTrue(Duration.ofSeconds(60), Duration.ofSeconds(1),
                () -> "COMPLETED".equals(paymentStatus(pg, orderId)),
                "заказ %s: дубль eventId не должен сломать обработку — платёж COMPLETED "
                        + "(задача 15: маркер processed_order_events) — смотри логи "
                        + "payment-service", orderId);
        Wait.untilTrue(Duration.ofSeconds(10), Duration.ofMillis(500),
                () -> paymentCount(pg, orderId) == 1,
                "заказ %s: ровно 1 платёж после дубля eventId (факт: %d)",
                orderId, paymentCount(pg, orderId));
        assertThat(paymentCount(pg, orderId))
                .as("заказ %s: ровно 1 платёж (идемпотентность по eventId не сломана "
                        + "версионированием)", orderId)
                .isEqualTo(1);
    }

    // ============================ ХЕЛПЕРЫ ============================

    /** Listener-контейнер payment-service в состоянии RUNNING (group payments-group). */
    private static boolean listenerRunning(KafkaListenerEndpointRegistry registry) {
        return registry.getListenerContainers().stream()
                .filter(c -> KafkaConstants.PAYMENTS_CONSUMER_GROUP.equals(c.getGroupId()))
                .findFirst()
                .map(MessageListenerContainer::isRunning)
                .orElse(false);
    }

    /** Конверт OrderCreated v{version} (ручной JSON — старые версии вручную). */
    private static String orderCreatedEnvelope(String customerId, String amount,
                                               UUID orderId, int version) {
        ObjectNode root = MAPPER.createObjectNode();
        root.put("eventId", UUID.randomUUID().toString());
        root.put("eventType", KafkaConstants.EVENT_ORDER_CREATED);
        root.put("eventVersion", version);
        root.put("occurredAt", java.time.Instant.now().toString());
        root.put("correlationId", "t22-correlation-" + orderId);
        ObjectNode payload = root.putObject("payload");
        payload.put("orderId", orderId.toString());
        payload.put("customerId", customerId);
        payload.put("amount", new java.math.BigDecimal(amount).doubleValue());
        if (version >= 2) {
            payload.put("productId", "product-1");
            payload.put("quantity", 1);
        }
        if (version >= 3) {
            payload.put("channel", "web");
        }
        try {
            return MAPPER.writeValueAsString(root);
        } catch (com.fasterxml.jackson.core.JsonProcessingException e) {
            throw new IllegalStateException(e);
        }
    }

    /** Валидный v4-конверт, но amount — СТРОКОЙ (смена типа — несовместимость). */
    private static String orderCreatedEnvelopeBrokenAmount(String customerId, UUID orderId,
                                                           int version) {
        ObjectNode root = MAPPER.createObjectNode();
        root.put("eventId", UUID.randomUUID().toString());
        root.put("eventType", KafkaConstants.EVENT_ORDER_CREATED);
        root.put("eventVersion", version);
        root.put("occurredAt", java.time.Instant.now().toString());
        root.put("correlationId", "t22-correlation-" + orderId);
        ObjectNode payload = root.putObject("payload");
        payload.put("orderId", orderId.toString());
        payload.put("customerId", customerId);
        payload.put("amount", "100.00"); // строка вместо числа — JSON Schema отклонит
        payload.put("productId", "product-1");
        payload.put("quantity", 1);
        payload.put("channel", "web");
        try {
            return MAPPER.writeValueAsString(root);
        } catch (com.fasterxml.jackson.core.JsonProcessingException e) {
            throw new IllegalStateException(e);
        }
    }

    /** Заменить eventId конверта на заданный (для проверки дублей). */
    private static String envelopeWithEventId(String envelope, UUID eventId) {
        try {
            ObjectNode root = (ObjectNode) MAPPER.readTree(envelope);
            root.put("eventId", eventId.toString());
            return MAPPER.writeValueAsString(root);
        } catch (com.fasterxml.jackson.core.JsonProcessingException e) {
            throw new IllegalStateException(e);
        }
    }

    private static Producer<String, String> producer(String bootstrap) {
        return new KafkaProducer<>(Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap,
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
                org.apache.kafka.common.serialization.StringSerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
                org.apache.kafka.common.serialization.StringSerializer.class,
                ProducerConfig.ACKS_CONFIG, "all"));
    }

    private static boolean completedFor(UUID orderId, TestPostgres pg) {
        return "COMPLETED".equals(paymentStatus(pg, orderId));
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
