package com.example.mq.tasks;

import com.example.mq.common.KafkaConstants;
import com.example.mq.inventory.InventoryApplication;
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
 * Задача 19 SagaHappyPath (docs/learning-map.md): полный E2E saga —
 * оплата + резерв товара, заказ до CONFIRMED.
 *
 * <p>Сценарий (проверки — НАПРЯМУЮ через Kafka/SQL):
 * <ol>
 *   <li>POST /api/orders (товар, qty 2) → E2E: платёж COMPLETED →
 *       inventory: резерв RESERVED, available −2 / reserved +2 (SQL)
 *       → InventoryReserved (inventory.events) → order CONFIRMED +
 *       OrderConfirmed (orders.events);</li>
 *   <li>ровно по одному событию каждого типа на заказ (без дублей):
 *       OrderCreated/OrderPaid/OrderConfirmed (orders.events),
 *       PaymentCompleted (payments.events), InventoryReserved
 *       (inventory.events).</li>
 * </ol>
 *
 * <p>Поднято: order-service (@SpringBootTest, Kafka-режим) +
 * payment-service + inventory-service (ServiceApps, Kafka-режим);
 * общий Kafka + Postgres (orderdb + paymentdb + inventorydb).
 */
@Disabled("Задача 19 SagaHappyPath: включите после выполнения (снять @Disabled — см. docs/learning-prompts.md)")
@Tag("task19")
@EnabledIf("com.example.mq.tasks.test.DockerCondition#isDockerAvailable")
@SpringBootTest(classes = OrderApplication.class,
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class Task19Test {

    static final ServiceApps APPS = new ServiceApps();
    static ConfigurableApplicationContext PAYMENT_APP;
    static ConfigurableApplicationContext INVENTORY_APP;

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry registry) {
        TestProps.db(registry, TaskContainers.pg("orderdb", "test-postgres-init.sql"), "orderdb");
        TestProps.kafka(registry, TaskContainers.kafka());
    }

    @Autowired
    private TestRestTemplate rest; // к order-service (вход)

    @BeforeAll
    static void startApps() {
        TestPostgres pg = TaskContainers.pg("orderdb", "test-postgres-init.sql");
        TestKafkaBroker kafka = TaskContainers.kafka();
        PAYMENT_APP = APPS.start(PaymentApplication.class,
                TestProps.dbAndKafkaArgs(pg, "paymentdb", kafka));
        INVENTORY_APP = APPS.start(InventoryApplication.class,
                TestProps.dbAndKafkaArgs(pg, "inventorydb", kafka));
    }

    @AfterAll
    static void tearDown() {
        APPS.close();
        TaskContainers.close();
    }

    @Test
    void sagaHappyPath_orderConfirmed_paymentCompleted_stockReserved() {
        TestPostgres pg = TaskContainers.pg("orderdb", "test-postgres-init.sql");
        TestKafkaBroker kafka = TaskContainers.kafka();
        String bootstrap = kafka.bootstrapServers();

        int quantity = 2;
        String productId = "product-1";
        int initialAvailable = stock(pg, productId, "available_quantity");
        int initialReserved = stock(pg, productId, "reserved_quantity");

        UUID orderId = createOrder("t19-customer", "100.00", productId, quantity);

        // saga завершена: заказ CONFIRMED (оплата + резерв товара)
        Wait.untilTrue(Duration.ofSeconds(60), Duration.ofMillis(500),
                () -> "CONFIRMED".equals(orderStatus(pg, orderId)),
                "заказ %s: статус не стал CONFIRMED — полный happy path saga: "
                        + "PAID (задачи 10/15/17/18) -> резерв inventory-service по "
                        + "PaymentCompleted (задача 19: @KafkaListener payments.events, "
                        + "group inventory-group, движение остатка) -> InventoryReserved "
                        + "-> order-service CONFIRMED (задача 19: "
                        + "KafkaInventoryEventsListener + handleInventoryReserved). "
                        + "Смотри логи payment/inventory/order-сервисов", orderId);

        assertThat(paymentStatus(pg, orderId))
                .as("заказ %s: платёж COMPLETED (оплата в saga)", orderId)
                .isEqualTo("COMPLETED");
        assertThat((String) Sql.one(pg.jdbcUrlFor("inventorydb"), pg.username(), pg.password(),
                        "SELECT status FROM reservations WHERE order_id = ?", orderId))
                .as("заказ %s: резерв должен быть RESERVED (задача 19)", orderId)
                .isEqualTo("RESERVED");
        assertThat(stock(pg, productId, "available_quantity"))
                .as("товар %s: available должен уменьшиться на количество (%d)",
                        productId, quantity)
                .isEqualTo(initialAvailable - quantity);
        assertThat(stock(pg, productId, "reserved_quantity"))
                .as("товар %s: reserved должен увеличиться на количество (%d)",
                        productId, quantity)
                .isEqualTo(initialReserved + quantity);

        // события всех типов на месте (wait-читатели)
        try (KafkaConsumer<String, String> ordersWait = KafkaOps.consumer(
                bootstrap, "task19-wait-o-" + UUID.randomUUID());
             KafkaConsumer<String, String> invWait = KafkaOps.consumer(
                bootstrap, "task19-wait-i-" + UUID.randomUUID())) {
            Wait.untilTrue(Duration.ofSeconds(30), Duration.ofMillis(500),
                    () -> KafkaOps.hasEvent(ordersWait, KafkaConstants.ORDERS_EVENTS_TOPIC,
                            KafkaConstants.EVENT_ORDER_CONFIRMED, orderId.toString())
                            && KafkaOps.hasEvent(invWait, KafkaConstants.INVENTORY_EVENTS_TOPIC,
                            KafkaConstants.EVENT_INVENTORY_RESERVED, orderId.toString()),
                    "заказ %s: в темах должны быть OrderConfirmed (orders.events) и "
                            + "InventoryReserved (inventory.events) — смотри логи сервисов",
                    orderId);
        }

        // ровно по одному событию каждого типа (чтение тем до «успокоения»)
        List<ConsumerRecord<String, String>> ordersRecords = KafkaOps.readAllSettled(
                bootstrap, KafkaConstants.ORDERS_EVENTS_TOPIC,
                "task19-count-o-" + UUID.randomUUID(), Duration.ofSeconds(20));
        List<ConsumerRecord<String, String>> paymentsRecords = KafkaOps.readAllSettled(
                bootstrap, KafkaConstants.PAYMENTS_EVENTS_TOPIC,
                "task19-count-p-" + UUID.randomUUID(), Duration.ofSeconds(20));
        List<ConsumerRecord<String, String>> inventoryRecords = KafkaOps.readAllSettled(
                bootstrap, KafkaConstants.INVENTORY_EVENTS_TOPIC,
                "task19-count-i-" + UUID.randomUUID(), Duration.ofSeconds(20));

        assertExactlyOne(ordersRecords, orderId, KafkaConstants.EVENT_ORDER_CREATED,
                KafkaConstants.ORDERS_EVENTS_TOPIC);
        assertExactlyOne(ordersRecords, orderId, KafkaConstants.EVENT_ORDER_PAID,
                KafkaConstants.ORDERS_EVENTS_TOPIC);
        assertExactlyOne(ordersRecords, orderId, KafkaConstants.EVENT_ORDER_CONFIRMED,
                KafkaConstants.ORDERS_EVENTS_TOPIC);
        assertExactlyOne(paymentsRecords, orderId, KafkaConstants.EVENT_PAYMENT_COMPLETED,
                KafkaConstants.PAYMENTS_EVENTS_TOPIC);
        assertExactlyOne(inventoryRecords, orderId, KafkaConstants.EVENT_INVENTORY_RESERVED,
                KafkaConstants.INVENTORY_EVENTS_TOPIC);
    }

    // ============================ ХЕЛПЕРЫ ============================

    private UUID createOrder(String customerId, String amount, String productId,
                             int quantity) {
        ResponseEntity<Map> created = rest.postForEntity("/api/orders",
                Map.of("customerId", customerId, "amount", new BigDecimal(amount),
                        "productId", productId, "quantity", quantity),
                Map.class);
        assertThat(created.getStatusCode().value())
                .as("POST /api/orders должен вернуть 201 (получено: %s, тело: %s)",
                        created.getStatusCode().value(), created.getBody())
                .isEqualTo(201);
        return UUID.fromString(String.valueOf(created.getBody().get("id")));
    }

    /** Число записей списка с key=orderId и x-event-type=type. */
    private static int countByType(List<ConsumerRecord<String, String>> records,
                                   UUID orderId, String type) {
        long n = records.stream()
                .filter(r -> orderId.equals(r.key())
                        && type.equals(KafkaOps.header(r, KafkaConstants.EVENT_TYPE_HEADER)))
                .count();
        return (int) n;
    }

    private static void assertExactlyOne(List<ConsumerRecord<String, String>> records,
                                         UUID orderId, String type, String topic) {
        assertThat(countByType(records, orderId, type))
                .as("заказ %s: ровно 1 событие %s в теме %s (без дублей — идемпотентные "
                        + "consumer'ы, задачи 15-18)", orderId, type, topic)
                .isEqualTo(1);
    }

    private static int stock(TestPostgres pg, String productId, String column) {
        return ((Number) Sql.one(pg.jdbcUrlFor("inventorydb"), pg.username(), pg.password(),
                "SELECT " + column + " FROM inventory_items WHERE product_id = ?", productId))
                .intValue();
    }

    private static String orderStatus(TestPostgres pg, UUID orderId) {
        return (String) Sql.one(pg.jdbcUrlFor("orderdb"), pg.username(), pg.password(),
                "SELECT status FROM orders WHERE id = ?", orderId);
    }

    private static String paymentStatus(TestPostgres pg, UUID orderId) {
        return (String) Sql.one(pg.jdbcUrlFor("paymentdb"), pg.username(), pg.password(),
                "SELECT status FROM payments WHERE order_id = ?", orderId);
    }
}
