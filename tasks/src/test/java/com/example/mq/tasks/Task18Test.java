package com.example.mq.tasks;

import com.example.mq.common.EventEnvelopeCodec;
import com.example.mq.common.InventoryReservedEvent;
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

import java.math.BigDecimal;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Задача 18 Inbox (docs/learning-map.md): saga-событие обрабатывается ОДИН
 * раз — eventId-маркер (processed_saga_events, inbox) в одной транзакции с
 * бизнес-операцией; дубль eventId и дубль по статусу (заказ уже CONFIRMED)
 * не запускают второго подтверждения.
 *
 * <p>Сценарии (проверки — НАПРЯМУЮ через Kafka/SQL):
 * <ol>
 *   <li>заказ доведён до PAID (оплата через outbox, задачи 10-17);</li>
 *   <li>InventoryReserved (напрямую в inventory.events) → PAID →
 *       CONFIRMED, ровно 1 OrderConfirmed в orders.events, ровно 1 строка
 *       eventId в processed_saga_events;</li>
 *   <li>повтор ТА ЖЕ ЗАПИСИ (тот же eventId) → no-op по маркеру;</li>
 *   <li>InventoryReserved с НОВЫМ eventId, заказ уже CONFIRMED → no-op по
 *       guard'у статуса (без «второго подтверждения»).</li>
 * </ol>
 *
 * <p>Поднято: order-service (@SpringBootTest, Kafka-режим) +
 * payment-service (ServiceApps, Kafka-режим); общий Kafka + Postgres
 * (orderdb + paymentdb). InventoryReserved публикуется напрямую —
 * inventory-service не нужен.
 */
@Disabled("Задача 18 Inbox: включите после выполнения (снять @Disabled — см. docs/learning-prompts.md)")
@Tag("task18")
@EnabledIf("com.example.mq.tasks.test.DockerCondition#isDockerAvailable")
@SpringBootTest(classes = OrderApplication.class,
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class Task18Test {

    static final ServiceApps APPS = new ServiceApps();
    static ConfigurableApplicationContext PAYMENT_APP;

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry registry) {
        TestProps.db(registry, TaskContainers.pg("orderdb", "test-postgres-init.sql"), "orderdb");
        TestProps.kafka(registry, TaskContainers.kafka());
    }

    @Autowired
    private TestRestTemplate rest; // к order-service (вход)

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
    void inventoryReserved_processedOnce_noSecondConfirmationOnDuplicates() {
        TestPostgres pg = TaskContainers.pg("orderdb", "test-postgres-init.sql");
        TestKafkaBroker kafka = TaskContainers.kafka();
        String bootstrap = kafka.bootstrapServers();
        EventEnvelopeCodec codec = new EventEnvelopeCodec(EventEnvelopeCodec.defaultMapper());

        // 1) заказ доведён до PAID (REST -> outbox -> payment -> PaymentCompleted)
        UUID orderId = createOrder("t18-customer", "100.00");
        Wait.untilTrue(Duration.ofSeconds(60), Duration.ofMillis(500),
                () -> "PAID".equals(orderStatus(pg, orderId)),
                "заказ %s: статус не стал PAID — нужен для проверки inbox (оплата "
                        + "через outbox, задачи 10-17) — смотри логи сервисов",
                orderId);

        InventoryReservedEvent e1 = InventoryReservedEvent.forOrder(
                orderId, "product-1", 1, "t18-corr-1");
        String json1 = encode(codec, KafkaConstants.EVENT_INVENTORY_RESERVED, e1);
        InventoryReservedEvent e2 = InventoryReservedEvent.forOrder(
                orderId, "product-1", 1, "t18-corr-2");
        String json2 = encode(codec, KafkaConstants.EVENT_INVENTORY_RESERVED, e2);

        try (Admin admin = KafkaOps.admin(bootstrap);
             Producer<String, String> producer = KafkaOps.producer(bootstrap);
             KafkaConsumer<String, String> waitReader = KafkaOps.consumer(
                     bootstrap, "task18-wait-" + UUID.randomUUID())) {

            // 2) первый InventoryReserved → PAID -> CONFIRMED + OrderConfirmed
            KafkaOps.send(producer, KafkaConstants.INVENTORY_EVENTS_TOPIC,
                    orderId.toString(), json1);
            Wait.untilTrue(Duration.ofSeconds(40), Duration.ofMillis(500),
                    () -> "CONFIRMED".equals(orderStatus(pg, orderId)),
                    "заказ %s: статус не стал CONFIRMED после InventoryReserved — "
                            + "order-service должен иметь saga-хэндлер (PAID -> "
                            + "CONFIRMED + OrderConfirmed): @KafkaListener на "
                            + "inventory.events, group orders-inventory-group, "
                            + "handleInventoryReserved с inbox-маркером (задача 18) — "
                            + "смотри логи order-service", orderId);
            Wait.untilTrue(Duration.ofSeconds(30), Duration.ofMillis(500),
                    () -> KafkaOps.hasEvent(waitReader, KafkaConstants.ORDERS_EVENTS_TOPIC,
                            KafkaConstants.EVENT_ORDER_CONFIRMED, orderId.toString()),
                    "заказ %s: в orders.events нет OrderConfirmed — он должен быть "
                            + "опубликован (через outbox) при PAID -> CONFIRMED "
                            + "(задача 18) — смотри логи order-service", orderId);

            // 3) повтор ТА ЖЕ ЗАПИСИ (тот же eventId) → no-op по inbox-маркеру
            KafkaOps.send(producer, KafkaConstants.INVENTORY_EVENTS_TOPIC,
                    orderId.toString(), json1);
            Wait.untilTrue(Duration.ofSeconds(30), Duration.ofMillis(500),
                    () -> lagIsZero(admin),
                    "заказ %s: lag группы %s по inventory.events не стал 0 — обе "
                            + "записи (оригинал + дубль) должны быть прочитаны и "
                            + "ack'нуты (задача 18)",
                    orderId, KafkaConstants.ORDERS_INVENTORY_CONSUMER_GROUP);

            // 4) НОВЫЙ eventId, заказ уже CONFIRMED → no-op по guard'у статуса
            KafkaOps.send(producer, KafkaConstants.INVENTORY_EVENTS_TOPIC,
                    orderId.toString(), json2);
            Wait.untilTrue(Duration.ofSeconds(30), Duration.ofMillis(500),
                    () -> lagIsZero(admin),
                    "заказ %s: запись с новым eventId должна быть прочитана "
                            + "(и проигнорирована: заказ уже CONFIRMED)", orderId);

            // финальные «ровно N»: дубли (если бы были) к этому моменту опубликованы
            List<ConsumerRecord<String, String>> ordersRecords = KafkaOps.readAllSettled(
                    bootstrap, KafkaConstants.ORDERS_EVENTS_TOPIC,
                    "task18-count-" + UUID.randomUUID(), Duration.ofSeconds(20));
            assertThat(countByType(ordersRecords, orderId,
                            KafkaConstants.EVENT_ORDER_CONFIRMED))
                    .as("заказ %s: ровно 1 OrderConfirmed — дубль eventId (маркер) и "
                            + "бизнес-дубль (guard по статусу) не создали второго "
                            + "подтверждения (задача 18: inbox)", orderId)
                    .isEqualTo(1);
            assertThat(markerCountByEvent(pg, e1.eventId()))
                    .as("заказ %s: ровно 1 строка eventId в processed_saga_events "
                            + "(inbox, задача 18)", orderId)
                    .isEqualTo(1);
            assertThat(orderStatus(pg, orderId))
                    .as("заказ %s: статус остаётся CONFIRMED", orderId)
                    .isEqualTo("CONFIRMED");
        }
    }

    // ============================ ХЕЛПЕРЫ ============================

    private UUID createOrder(String customerId, String amount) {
        ResponseEntity<Map> created = rest.postForEntity("/api/orders",
                Map.of("customerId", customerId, "amount", new BigDecimal(amount),
                        "productId", "product-1", "quantity", 1),
                Map.class);
        assertThat(created.getStatusCode().value())
                .as("POST /api/orders должен вернуть 201 (получено: %s, тело: %s)",
                        created.getStatusCode().value(), created.getBody())
                .isEqualTo(201);
        return UUID.fromString(String.valueOf(created.getBody().get("id")));
    }

    private static String encode(EventEnvelopeCodec codec, String eventType, Object event) {
        try {
            return codec.encode(eventType, event);
        } catch (Exception e) {
            throw new IllegalStateException("тестовый код: не удалось закодировать "
                    + "событие " + eventType, e);
        }
    }

    private static boolean lagIsZero(Admin admin) {
        Long lag = KafkaOps.totalLag(admin, KafkaConstants.ORDERS_INVENTORY_CONSUMER_GROUP,
                KafkaConstants.INVENTORY_EVENTS_TOPIC);
        return lag != null && lag == 0;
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

    private static int markerCountByEvent(TestPostgres pg, UUID eventId) {
        return Sql.count(pg.jdbcUrlFor("orderdb"), pg.username(), pg.password(),
                "SELECT count(*) FROM processed_saga_events WHERE event_id = ?", eventId);
    }

    private static String orderStatus(TestPostgres pg, UUID orderId) {
        return (String) Sql.one(pg.jdbcUrlFor("orderdb"), pg.username(), pg.password(),
                "SELECT status FROM orders WHERE id = ?", orderId);
    }
}
