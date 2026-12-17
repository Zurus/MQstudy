package com.example.mq.tasks;

import com.example.mq.common.EventEnvelopeCodec;
import com.example.mq.common.KafkaConstants;
import com.example.mq.common.OrderCreatedEvent;
import com.example.mq.inventory.InventoryApplication;
import com.example.mq.inventory.service.InventoryService;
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
import org.apache.kafka.clients.producer.Producer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIf;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Задача 16 BusinessIdempotency (docs/learning-map.md): событие с НОВЫМ
 * eventId на тот же бизнес-ключ не создаёт второй платёж/резерв (защита —
 * unique-ограничения БД: payments.order_id / reservations(order_id,
 * product_id) + guard'ы в сервисах).
 *
 * <p>Сценарии (проверки — НАПРЯМУЮ через Kafka/SQL):
 * <ol>
 *   <li>два РАЗНЫХ OrderCreated (новые eventIds) на тот же orderId →
 *       ровно 1 платёж и 1 PaymentCompleted;</li>
 *   <li>два РАЗНЫХ PaymentCompleted (новые eventIds) на тот же
 *       orderId+product (прямые вызовы InventoryService) → ровно 1
 *       резерв, без второй строки.</li>
 * </ol>
 *
 * <p>Поднято: inventory-service (@SpringBootTest, Kafka-режим — прямой
 * вызов InventoryService) + payment-service (ServiceApps, Kafka-режим);
 * общий Kafka + Postgres (inventorydb + paymentdb).
 */
@Disabled("Задача 16 BusinessIdempotency: включите после выполнения (снять @Disabled — см. docs/learning-prompts.md)")
@Tag("task16")
@EnabledIf("com.example.mq.tasks.test.DockerCondition#isDockerAvailable")
@SpringBootTest(classes = InventoryApplication.class,
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class Task16Test {

    static final ServiceApps APPS = new ServiceApps();
    static ConfigurableApplicationContext PAYMENT_APP;

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry registry) {
        TestProps.db(registry, TaskContainers.pg("inventorydb", "test-postgres-init.sql"), "inventorydb");
        TestProps.kafka(registry, TaskContainers.kafka());
    }

    @Autowired
    private InventoryService inventoryService; // для сценария 2 (прямые вызовы)

    @BeforeAll
    static void startPayment() {
        TestPostgres pg = TaskContainers.pg("inventorydb", "test-postgres-init.sql");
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
    void newEventId_sameOrder_noSecondPayment() {
        TestPostgres pg = TaskContainers.pg("inventorydb", "test-postgres-init.sql");
        TestKafkaBroker kafka = TaskContainers.kafka();
        String bootstrap = kafka.bootstrapServers();
        EventEnvelopeCodec codec = new EventEnvelopeCodec(EventEnvelopeCodec.defaultMapper());

        UUID orderId = UUID.randomUUID();
        OrderCreatedEvent e1 = OrderCreatedEvent.forOrder(orderId, "t16-customer",
                new BigDecimal("100.00"), "t16-corr-1");
        OrderCreatedEvent e2 = OrderCreatedEvent.forOrder(orderId, "t16-customer",
                new BigDecimal("100.00"), "t16-corr-2");

        try (Admin admin = KafkaOps.admin(bootstrap);
             Producer<String, String> producer = KafkaOps.producer(bootstrap)) {

            // два РАЗНЫХ события (новые eventIds) на один и тот же orderId
            KafkaOps.send(producer, KafkaConstants.ORDERS_EVENTS_TOPIC, orderId.toString(),
                    encode(codec, KafkaConstants.EVENT_ORDER_CREATED, e1));
            KafkaOps.send(producer, KafkaConstants.ORDERS_EVENTS_TOPIC, orderId.toString(),
                    encode(codec, KafkaConstants.EVENT_ORDER_CREATED, e2));

            Wait.untilTrue(Duration.ofSeconds(60), Duration.ofMillis(500),
                    () -> "COMPLETED".equals(paymentStatus(pg, orderId)),
                    "заказ %s: платёж не стал COMPLETED — payment-service должен "
                            + "обработать OrderCreated (задача 10) — смотри логи "
                            + "payment-service", orderId);
            Wait.untilTrue(Duration.ofSeconds(30), Duration.ofMillis(500),
                    () -> {
                        Long lag = KafkaOps.totalLag(admin,
                                KafkaConstants.PAYMENTS_CONSUMER_GROUP,
                                KafkaConstants.ORDERS_EVENTS_TOPIC);
                        return lag != null && lag == 0;
                    },
                    "заказ %s: обе записи (два разных eventId) должны быть прочитаны "
                            + "группой %s (второй — пропущен по бизнес-ключу)",
                    orderId, KafkaConstants.PAYMENTS_CONSUMER_GROUP);

            assertThat(paymentCount(pg, orderId))
                    .as("заказ %s: ровно 1 платёж — событие с новым eventId на тот же "
                            + "orderId не создало второго (задача 16: business "
                            + "idempotency, unique payments.order_id)", orderId)
                    .isEqualTo(1);
            assertThat(countByType(readSettled(bootstrap, KafkaConstants.PAYMENTS_EVENTS_TOPIC,
                            "task16-paycount-" + UUID.randomUUID()),
                    orderId, KafkaConstants.EVENT_PAYMENT_COMPLETED))
                    .as("заказ %s: ровно 1 PaymentCompleted — «второй платёж» не "
                            + "опубликован (задача 16)", orderId)
                    .isEqualTo(1);
        }
    }

    @Test
    void newEventId_sameOrderProduct_singleReservation() {
        TestPostgres pg = TaskContainers.pg("inventorydb", "test-postgres-init.sql");

        UUID orderId = UUID.randomUUID();
        // два РАЗНЫХ события (новые eventIds) на тот же orderId + product
        inventoryService.processPaymentCompleted(UUID.randomUUID(), orderId,
                "product-1", 1, "t16-corr-1");
        inventoryService.processPaymentCompleted(UUID.randomUUID(), orderId,
                "product-1", 1, "t16-corr-2");

        assertThat(reservationCountByOrder(pg, orderId))
                .as("заказ %s: ровно 1 резерв — событие с новым eventId на тот же "
                        + "orderId+product не создало второго (задача 16: business "
                        + "idempotency, unique (order_id, product_id))", orderId)
                .isEqualTo(1);
        assertThat((String) Sql.one(pg.jdbcUrlFor("inventorydb"), pg.username(), pg.password(),
                        "SELECT status FROM reservations WHERE order_id = ?", orderId))
                .as("заказ %s: единственный резерв — RESERVED", orderId)
                .isEqualTo("RESERVED");
    }

    // ============================ ХЕЛПЕРЫ ============================

    private static String encode(EventEnvelopeCodec codec, String eventType, Object event) {
        try {
            return codec.encode(eventType, event);
        } catch (Exception e) {
            throw new IllegalStateException("тестовый код: не удалось закодировать "
                    + "событие " + eventType, e);
        }
    }

    /** Прочитать тему до «успокоения» (для ассертов «ровно N»). */
    private static List<ConsumerRecord<String, String>> readSettled(
            String bootstrap, String topic, String group) {
        return KafkaOps.readAllSettled(bootstrap, topic, group, Duration.ofSeconds(20));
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

    private static String paymentStatus(TestPostgres pg, UUID orderId) {
        return (String) Sql.one(pg.jdbcUrlFor("paymentdb"), pg.username(), pg.password(),
                "SELECT status FROM payments WHERE order_id = ?", orderId);
    }

    private static int paymentCount(TestPostgres pg, UUID orderId) {
        return Sql.count(pg.jdbcUrlFor("paymentdb"), pg.username(), pg.password(),
                "SELECT count(*) FROM payments WHERE order_id = ?", orderId);
    }

    private static int reservationCountByOrder(TestPostgres pg, UUID orderId) {
        return Sql.count(pg.jdbcUrlFor("inventorydb"), pg.username(), pg.password(),
                "SELECT count(*) FROM reservations WHERE order_id = ?", orderId);
    }
}
