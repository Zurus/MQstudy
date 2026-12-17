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
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.Producer;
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
import org.springframework.web.client.RestTemplate;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Задача 20 SagaCompensation (docs/learning-map.md): нехватка товара
 * разворачивает saga — InventoryFailed → PAID → CANCELLING + OrderCancelled
 * → платёж REFUNDED + PaymentRefunded → заказ CANCELLED; дубль InventoryFailed
 * (тот же eventId) не запускает вторую компенсацию (inbox, задача 18).
 *
 * <p>Сценарии (проверки — НАПРЯМУЮ через Kafka/SQL):
 * <ol>
 *   <li>out-of-stock (inventory-симулятор) → новый заказ доходит до
 *       CANCELLED (E2E compensation): платёж REFUNDED, резерв FAILED;</li>
 *   <li>ровно 1 OrderCancelled (orders.events) и 1 PaymentRefunded
 *       (payments.events) — повтор InventoryFailed (тот же eventId) не
 *       создал второго отмены/возврата.</li>
 * </ol>
 *
 * <p>Поднято: order-service (@SpringBootTest, Kafka-режим) +
 * payment-service + inventory-service (ServiceApps, Kafka-режим);
 * общий Kafka + Postgres (orderdb + paymentdb + inventorydb).
 */
@Disabled("Задача 20 SagaCompensation: включите после выполнения (снять @Disabled — см. docs/learning-prompts.md)")
@Tag("task20")
@EnabledIf("com.example.mq.tasks.test.DockerCondition#isDockerAvailable")
@SpringBootTest(classes = OrderApplication.class,
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class Task20Test {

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
    void outOfStock_sagaRolledBack_toCancelled_singleCompensation() {
        TestPostgres pg = TaskContainers.pg("orderdb", "test-postgres-init.sql");
        TestKafkaBroker kafka = TaskContainers.kafka();
        String bootstrap = kafka.bootstrapServers();

        // out-of-stock: ВСЕ резервы → FAILED + InventoryFailed
        String inventoryBase = ServiceApps.baseUrl(INVENTORY_APP);
        RestTemplate inventoryRest = new RestTemplate();
        try {
            inventoryRest.postForEntity(inventoryBase + "/internal/simulator/out-of-stock",
                    null, Void.class);
        } catch (Exception e) {
            throw new IllegalStateException(
                    "тестовый код: не удалось включить out-of-stock на inventory-service", e);
        }

        UUID orderId;
        try {
            orderId = createOrder("t20-customer", "100.00", "product-1", 1);

            // saga развёрнута: заказ CANCELLED (компенсация завершена)
            Wait.untilTrue(Duration.ofSeconds(60), Duration.ofMillis(500),
                    () -> "CANCELLED".equals(orderStatus(pg, orderId)),
                    "заказ %s: статус не стал CANCELLED — при InventoryFailed saga "
                            + "должна развернуться: PAID -> CANCELLING + OrderCancelled "
                            + "(order-service, задача 20) -> платёж REFUNDED + "
                            + "PaymentRefunded (payment-service, задача 20) -> "
                            + "PaymentRefunded -> CANCELLED (order-service, задача 20). "
                            + "Смотри логи order/payment/inventory-сервисов", orderId);

            assertThat(paymentStatus(pg, orderId))
                    .as("заказ %s: платёж REFUNDED — компенсация оплаты (задача 20)",
                            orderId)
                    .isEqualTo("REFUNDED");
            assertThat((String) Sql.one(pg.jdbcUrlFor("inventorydb"), pg.username(), pg.password(),
                            "SELECT status FROM reservations WHERE order_id = ?", orderId))
                    .as("заказ %s: резерв FAILED (товар не выделен)", orderId)
                    .isEqualTo("FAILED");

            // дубль InventoryFailed (тот же eventId) не запускает вторую компенсацию
            try (Admin admin = KafkaOps.admin(bootstrap);
                 Producer<String, String> producer = KafkaOps.producer(bootstrap);
                 KafkaConsumer<String, String> findReader = KafkaOps.consumer(
                         bootstrap, "task20-find-" + UUID.randomUUID())) {
                ConsumerRecord<String, String> original = KafkaOps.awaitRecord(findReader,
                        KafkaConstants.INVENTORY_EVENTS_TOPIC, Duration.ofSeconds(30),
                        record -> orderId.equals(record.key())
                                && KafkaConstants.EVENT_INVENTORY_FAILED
                                .equals(KafkaOps.header(record, KafkaConstants.EVENT_TYPE_HEADER)));
                assertThat(original)
                        .as("заказ %s: в inventory.events должен быть InventoryFailed "
                                + "(отказ резерва, задача 19) — смотри логи "
                                + "inventory-service", orderId)
                        .isNotNull();
                // повтор ровно той же записи (тот же eventId)
                KafkaOps.send(producer, KafkaConstants.INVENTORY_EVENTS_TOPIC,
                        orderId.toString(), original.value());
                Wait.untilTrue(Duration.ofSeconds(30), Duration.ofMillis(500),
                        () -> {
                            Long lag = KafkaOps.totalLag(admin,
                                    KafkaConstants.ORDERS_INVENTORY_CONSUMER_GROUP,
                                    KafkaConstants.INVENTORY_EVENTS_TOPIC);
                            return lag != null && lag == 0;
                        },
                        "заказ %s: дубль InventoryFailed должен быть прочитан и "
                                + "ack'нут (no-op по inbox-маркеру) — смотри логи "
                                + "order-service", orderId);
            }

            // финальные «ровно N» (дубли, если бы были, к этому моменту опубликованы)
            List<ConsumerRecord<String, String>> ordersRecords = KafkaOps.readAllSettled(
                    bootstrap, KafkaConstants.ORDERS_EVENTS_TOPIC,
                    "task20-count-o-" + UUID.randomUUID(), Duration.ofSeconds(20));
            List<ConsumerRecord<String, String>> paymentsRecords = KafkaOps.readAllSettled(
                    bootstrap, KafkaConstants.PAYMENTS_EVENTS_TOPIC,
                    "task20-count-p-" + UUID.randomUUID(), Duration.ofSeconds(20));
            assertThat(countByType(ordersRecords, orderId,
                            KafkaConstants.EVENT_ORDER_CANCELLED))
                    .as("заказ %s: ровно 1 OrderCancelled — дубль InventoryFailed "
                            + "(тот же eventId) не запустил вторую отмену (inbox, "
                            + "задачи 18/20)", orderId)
                    .isEqualTo(1);
            assertThat(countByType(paymentsRecords, orderId,
                            KafkaConstants.EVENT_PAYMENT_REFUNDED))
                    .as("заказ %s: ровно 1 PaymentRefunded — повтор не создал "
                            + "второго возврата (business idempotency, задача 20)",
                            orderId)
                    .isEqualTo(1);
            assertThat(orderStatus(pg, orderId))
                    .as("заказ %s: финальный статус CANCELLED", orderId)
                    .isEqualTo("CANCELLED");
        } finally {
            // снять out-of-stock
            try {
                inventoryRest.delete(inventoryBase + "/internal/simulator/out-of-stock");
            } catch (Exception ignored) {
                // тестовый код: снятие симулятора не влияет на результаты
            }
        }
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

    private static String orderStatus(TestPostgres pg, UUID orderId) {
        return (String) Sql.one(pg.jdbcUrlFor("orderdb"), pg.username(), pg.password(),
                "SELECT status FROM orders WHERE id = ?", orderId);
    }

    private static String paymentStatus(TestPostgres pg, UUID orderId) {
        return (String) Sql.one(pg.jdbcUrlFor("paymentdb"), pg.username(), pg.password(),
                "SELECT status FROM payments WHERE order_id = ?", orderId);
    }
}
