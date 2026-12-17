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
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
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
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Задача 17 TransactionalOutbox (docs/learning-map.md): событие пишется в
 * таблицу outbox в ТОЙ ЖЕ бизнес-транзакции, что и заказ; публикация в
 * Kafka — отдельным relay (PENDING → orders.events → PROCESSED).
 *
 * <p>Сценарии (проверки — НАПРЯМУЮ через Kafka/SQL):
 * <ol>
 *   <li>атомарность: POST /api/orders → 201 → заказ И outbox-строка
 *       (ORDER_CREATED, payload с eventId) на месте; fault
 *       AFTER_ORDER_SAVE → HTTP 5xx, транзакция откатилась — ни заказа,
 *       ни outbox-строки;</li>
 *   <li>relay: ровно 1 OrderCreated в orders.events (key=orderId); строка
 *       outbox PROCESSED, processed_at заполнен, retry_count = 0; E2E:
 *       платёж COMPLETED.</li>
 * </ol>
 *
 * <p>Поднято: order-service (@SpringBootTest, Kafka-режим, быстрый relay:
 * poll-interval 300ms) + payment-service (ServiceApps, Kafka-режим);
 * общий Kafka + Postgres (orderdb + paymentdb).
 */
@Disabled("Задача 17 TransactionalOutbox: включите после выполнения (снять @Disabled — см. docs/learning-prompts.md)")
@Tag("task17")
@EnabledIf("com.example.mq.tasks.test.DockerCondition#isDockerAvailable")
@SpringBootTest(classes = OrderApplication.class,
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class Task17Test {

    static final ServiceApps APPS = new ServiceApps();
    static ConfigurableApplicationContext PAYMENT_APP;

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry registry) {
        TestProps.db(registry, TaskContainers.pg("orderdb", "test-postgres-init.sql"), "orderdb");
        TestProps.kafka(registry, TaskContainers.kafka());
        // быстрый relay (тест не ждёт дефолтных 500ms + 1s backoff)
        registry.add("app.outbox.poll-interval", () -> "300");
        registry.add("app.outbox.backoff-base", () -> "200ms");
    }

    @Autowired
    private TestRestTemplate rest; // к order-service (вход + fault-хуки)

    @BeforeAll
    static void startPayment() {
        TestPostgres pg = TaskContainers.pg("orderdb", "test-postgres-init.sql");
        TestKafkaBroker kafka = TaskContainers.kafka();
        PAYMENT_APP = APPS.start(PaymentApplication.class,
                TestProps.dbAndKafkaArgs(pg, "paymentdb", kafka));
    }

    @AfterAll
    static void tearDown() {
        APPS.close();
        TaskContainers.close();
    }

    @Test
    void orderAndOutboxRow_committedAtomically() {
        TestPostgres pg = TaskContainers.pg("orderdb", "test-postgres-init.sql");

        // 1) норма: 201 → заказ и outbox-строка закоммичены вместе
        String customerId = "t17-atomic-" + UUID.randomUUID();
        ResponseEntity<Map> created = postOrder(customerId, "100.00");
        assertThat(created.getStatusCode().value()).isEqualTo(201);
        String orderId = String.valueOf(created.getBody().get("id"));

        Map<String, Object> row = outboxRow(pg, UUID.fromString(orderId));
        assertThat(row)
                .as("заказ %s: outbox-строка ORDER_CREATED должна быть закоммичена "
                        + "вместе с заказом (одна бизнес-транзакция, задача 17)", orderId)
                .isNotNull();
        assertThat(String.valueOf(row.get("status")))
                .as("заказ %s: статус outbox-строки (%s) — PENDING (relay ещё не "
                        + "успел) или PROCESSED", orderId, row.get("status"))
                .isIn("PENDING", "PROCESSED");
        String payload = String.valueOf(row.get("payload"));
        assertThat(payload)
                .as("заказ %s: payload outbox = событие OrderCreated (eventId, "
                        + "orderId, customerId) — idempotency key для consumer'а",
                        orderId)
                .contains(orderId).contains(customerId).contains("eventId");

        // 2) сбой «после сохранения заказа, до outbox» (one-shot): откат
        String customerId2 = "t17-fault-" + UUID.randomUUID();
        rest.postForEntity("/internal/outbox/fault/after-order-save", null, Void.class);
        try {
            ResponseEntity<Map> failed = postOrder(customerId2, "50.00");
            assertThat(failed.getStatusCode().value())
                    .as("заказ %s: сбой из outbox-транзакции уходит наверх "
                            + "(получено: %s)", customerId2, failed.getStatusCode().value())
                    .isGreaterThanOrEqualTo(500);
        } finally {
            rest.delete("/internal/outbox/fault/after-order-save");
        }
        // транзакция откатилась: ни заказа, ни outbox-строки
        try {
            Thread.sleep(500); // даём relay «уточнить» мир (он тут ни при чём)
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        assertThat(orderCountByCustomer(pg, customerId2))
                .as("customer %s: заказ НЕ закоммичен (откат бизнес-транзакции)",
                        customerId2)
                .isZero();
        assertThat(outboxCountByCustomer(pg, customerId2))
                .as("customer %s: outbox-строка НЕ появилась (тоже откатана) — "
                        + "нет «события без заказа»", customerId2)
                .isZero();
    }

    @Test
    void relayPublishesOrderCreated_marksProcessed_e2ePaymentCompleted() {
        TestPostgres pg = TaskContainers.pg("orderdb", "test-postgres-init.sql");
        TestKafkaBroker kafka = TaskContainers.kafka();
        String bootstrap = kafka.bootstrapServers();
        String customerId = "t17-relay-" + UUID.randomUUID();

        ResponseEntity<Map> created = postOrder(customerId, "100.00");
        assertThat(created.getStatusCode().value()).isEqualTo(201);
        UUID orderId = UUID.fromString(String.valueOf(created.getBody().get("id")));

        // relay публикует OrderCreated в orders.events (key = orderId)
        try (KafkaConsumer<String, String> waitReader = KafkaOps.consumer(
                bootstrap, "task17-wait-" + UUID.randomUUID())) {
            Wait.untilTrue(Duration.ofSeconds(30), Duration.ofMillis(300),
                    () -> KafkaOps.hasEvent(waitReader, KafkaConstants.ORDERS_EVENTS_TOPIC,
                            KafkaConstants.EVENT_ORDER_CREATED, orderId.toString()),
                    "заказ %s: в orders.events нет OrderCreated — relay должен "
                            + "опубликовать PENDING-запись outbox в Kafka (задача 17: "
                            + "OutboxRelay) — смотри логи order-service", orderId);

            // строка outbox помечена PROCESSED (broker ack): processed_at + retry_count
            Wait.untilTrue(Duration.ofSeconds(30), Duration.ofMillis(300),
                    () -> "PROCESSED".equals(outboxStatus(pg, orderId)),
                    "заказ %s: outbox-строка не стала PROCESSED — relay должен "
                            + "пометить её после ack брокера (задача 17)", orderId);
            Map<String, Object> row = outboxRow(pg, orderId);
            assertThat(row.get("processed_at"))
                    .as("заказ %s: processed_at заполнен relay'ем", orderId)
                    .isNotNull();
            assertThat(((Number) row.get("retry_count")).intValue())
                    .as("заказ %s: retry_count = 0 (успешная публикация с первой "
                            + "попытки)", orderId)
                    .isZero();

            // E2E: событие дошло до payment-service и оплачено
            Wait.untilTrue(Duration.ofSeconds(60), Duration.ofMillis(500),
                    () -> "COMPLETED".equals(paymentStatus(pg, orderId)),
                    "заказ %s: платёж не стал COMPLETED — путь через outbox "
                            + "orders.events -> payment-service должен работать "
                            + "(задачи 10 + 17) — смотри логи payment-service", orderId);
        }

        // ровно 1 событие — relay не публикует дублей
        List<ConsumerRecord<String, String>> records = KafkaOps.readAllSettled(
                bootstrap, KafkaConstants.ORDERS_EVENTS_TOPIC,
                "task17-count-" + UUID.randomUUID(), Duration.ofSeconds(20));
        long n = records.stream()
                .filter(r -> orderId.equals(r.key())
                        && KafkaConstants.EVENT_ORDER_CREATED
                        .equals(KafkaOps.header(r, KafkaConstants.EVENT_TYPE_HEADER)))
                .count();
        assertThat(n)
                .as("заказ %s: ровно 1 OrderCreated в orders.events (без дублей "
                        + "relay)", orderId)
                .isEqualTo(1);
    }

    // ============================ ХЕЛПЕРЫ ============================

    private ResponseEntity<Map> postOrder(String customerId, String amount) {
        return rest.postForEntity("/api/orders",
                Map.of("customerId", customerId, "amount", new BigDecimal(amount),
                        "productId", "product-1", "quantity", 1),
                Map.class);
    }

    private static Map<String, Object> outboxRow(TestPostgres pg, UUID orderId) {
        return Sql.row(pg.jdbcUrlFor("orderdb"), pg.username(), pg.password(),
                "SELECT status, payload, processed_at, retry_count FROM outbox "
                        + "WHERE aggregate_id = ? AND event_type = 'ORDER_CREATED' "
                        + "ORDER BY id DESC LIMIT 1",
                orderId);
    }

    private static String outboxStatus(TestPostgres pg, UUID orderId) {
        return (String) Sql.one(pg.jdbcUrlFor("orderdb"), pg.username(), pg.password(),
                "SELECT status FROM outbox WHERE aggregate_id = ? "
                        + "AND event_type = 'ORDER_CREATED' ORDER BY id DESC LIMIT 1",
                orderId);
    }

    private static int orderCountByCustomer(TestPostgres pg, String customerId) {
        return Sql.count(pg.jdbcUrlFor("orderdb"), pg.username(), pg.password(),
                "SELECT count(*) FROM orders WHERE customer_id = ?", customerId);
    }

    private static int outboxCountByCustomer(TestPostgres pg, String customerId) {
        return Sql.count(pg.jdbcUrlFor("orderdb"), pg.username(), pg.password(),
                "SELECT count(*) FROM outbox WHERE payload LIKE ?", "%" + customerId + "%");
    }

    private static String paymentStatus(TestPostgres pg, UUID orderId) {
        return (String) Sql.one(pg.jdbcUrlFor("paymentdb"), pg.username(), pg.password(),
                "SELECT status FROM payments WHERE order_id = ?", orderId);
    }
}
