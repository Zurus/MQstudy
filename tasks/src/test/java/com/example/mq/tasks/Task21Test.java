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
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Задача 21 ConsumerConcurrency (docs/learning-map.md): конкурентные
 * доставки не создают дублей — защита на уровне БД (unique) +
 * business-защита, а не на уровне consumer'а.
 *
 * <p>Сценарии (проверки — НАПРЯМУЮ через Kafka/SQL):
 * <ol>
 *   <li>ДВА экземпляра payment-service (две consumer-группы) одновременно
 *       обрабатывают 10 OrderCreated с РАЗНЫМИ eventIds на один orderId →
 *       ровно 1 платёж и ровно 1 PaymentCompleted (без дублей);</li>
 *   <li>параллельные прямые вызовы InventoryService с 5 РАЗНЫМИ eventIds
 *       на один orderId+product → ровно 1 резерв и 1 движение остатка
 *       (победитель создаёт, остальные — no-op или unique-конфликт).</li>
 * </ol>
 *
 * <p>Поднято: inventory-service (@SpringBootTest, для прямых вызовов
 * InventoryService) + 2×payment-service (ServiceApps, разные
 * payments-consumer-group); общий Kafka + Postgres (paymentdb +
 * inventorydb).
 */
@Disabled("Задача 21 ConsumerConcurrency: включите после выполнения (снять @Disabled — см. docs/learning-prompts.md)")
@Tag("task21")
@EnabledIf("com.example.mq.tasks.test.DockerCondition#isDockerAvailable")
@SpringBootTest(classes = InventoryApplication.class,
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class Task21Test {

    static final ServiceApps APPS = new ServiceApps();
    static ConfigurableApplicationContext PAYMENT_1;
    static ConfigurableApplicationContext PAYMENT_2;
    static final String GROUP_1 = "task21-payments-group-1";
    static final String GROUP_2 = "task21-payments-group-2";

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry registry) {
        TestProps.db(registry, TaskContainers.pg("inventorydb", "test-postgres-init.sql"), "inventorydb");
        TestProps.kafka(registry, TaskContainers.kafka());
    }

    @Autowired
    private InventoryService inventoryService; // для сценария 2 (прямые параллельные вызовы)

    @BeforeAll
    static void startPayments() {
        TestPostgres pg = TaskContainers.pg("inventorydb", "test-postgres-init.sql");
        TestKafkaBroker kafka = TaskContainers.kafka();
        PAYMENT_1 = APPS.start(PaymentApplication.class,
                TestProps.dbAndKafkaArgs(pg, "paymentdb", kafka,
                        "app.kafka.payments-consumer-group", GROUP_1));
        PAYMENT_2 = APPS.start(PaymentApplication.class,
                TestProps.dbAndKafkaArgs(pg, "paymentdb", kafka,
                        "app.kafka.payments-consumer-group", GROUP_2));
    }

    @AfterAll
    static void tearDown() {
        APPS.close();
        TaskContainers.close();
    }

    @Test
    void twoPaymentGroups_sameOrder_singlePaymentSingleEvent() {
        TestPostgres pg = TaskContainers.pg("inventorydb", "test-postgres-init.sql");
        TestKafkaBroker kafka = TaskContainers.kafka();
        String bootstrap = kafka.bootstrapServers();
        EventEnvelopeCodec codec = new EventEnvelopeCodec(EventEnvelopeCodec.defaultMapper());

        UUID orderId = UUID.randomUUID();
        try (Admin admin = KafkaOps.admin(bootstrap);
             Producer<String, String> producer = KafkaOps.producer(bootstrap);
             KafkaConsumer<String, String> waitReader = KafkaOps.consumer(
                     bootstrap, "task21-wait-" + UUID.randomUUID())) {

            // 10 РАЗНЫХ событий (новые eventIds) на один orderId — две группы
            // обрабатывают их независимо (по одной копии на группу)
            for (int i = 0; i < 10; i++) {
                OrderCreatedEvent e = OrderCreatedEvent.forOrder(orderId, "t21-customer",
                        new BigDecimal("100.00"), "t21-corr-" + i);
                KafkaOps.send(producer, KafkaConstants.ORDERS_EVENTS_TOPIC, orderId.toString(),
                        encode(codec, KafkaConstants.EVENT_ORDER_CREATED, e));
            }

            // обе группы прочли и ack'нули ВСЕ 10 записей
            Wait.untilTrue(Duration.ofSeconds(90), Duration.ofMillis(500),
                    () -> lagIsZero(admin, GROUP_1) && lagIsZero(admin, GROUP_2),
                    "заказ %s: обе payment-группы (%s и %s) должны прочитать и "
                            + "ack'нуть все 10 OrderCreated (каждая — своя копия) — "
                            + "смотри логи payment-service", orderId, GROUP_1, GROUP_2);

            // платёж создан (одной из групп)
            Wait.untilTrue(Duration.ofSeconds(30), Duration.ofMillis(500),
                    () -> "COMPLETED".equals(paymentStatus(pg, orderId)),
                    "заказ %s: платёж не стал COMPLETED — одна из групп должна "
                            + "обработать OrderCreated (задача 10)", orderId);

            // ровно 1 платёж (unique payments.order_id + бизнес-guard, задача 16)
            assertThat(paymentCount(pg, orderId))
                    .as("заказ %s: ровно 1 платёж — две конкурентные consumer-группы "
                            + "не создали дубля (задача 21: защита на уровне БД + "
                            + "business, а не consumer'а)", orderId)
                    .isEqualTo(1);

            // ровно 1 PaymentCompleted
            Wait.untilTrue(Duration.ofSeconds(30), Duration.ofMillis(500),
                    () -> KafkaOps.hasEvent(waitReader, KafkaConstants.PAYMENTS_EVENTS_TOPIC,
                            KafkaConstants.EVENT_PAYMENT_COMPLETED, orderId.toString()),
                    "заказ %s: в payments.events должен быть PaymentCompleted "
                            + "(задачи 10/16)", orderId);
            List<ConsumerRecord<String, String>> records = KafkaOps.readAllSettled(
                    bootstrap, KafkaConstants.PAYMENTS_EVENTS_TOPIC,
                    "task21-count-" + UUID.randomUUID(), Duration.ofSeconds(20));
            assertThat(countByType(records, orderId, KafkaConstants.EVENT_PAYMENT_COMPLETED))
                    .as("заказ %s: ровно 1 PaymentCompleted — конкурентные группы не "
                            + "опубликовали дубля (задача 21)", orderId)
                    .isEqualTo(1);
        }
    }

    @Test
    void parallelReservations_sameOrderProduct_singleReservation() {
        TestPostgres pg = TaskContainers.pg("inventorydb", "test-postgres-init.sql");

        int initialAvailable = stock(pg, "product-1", "available_quantity");
        int initialReserved = stock(pg, "product-1", "reserved_quantity");

        UUID orderId = UUID.randomUUID();
        List<UUID> eventIds = List.of(UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(),
                UUID.randomUUID(), UUID.randomUUID());

        // 5 параллельных прямых вызовов: 5 РАЗНЫХ eventIds на один orderId+product
        List<CompletableFuture<Throwable>> results = new ArrayList<>();
        for (UUID eventId : eventIds) {
            results.add(CompletableFuture.supplyAsync(() -> {
                try {
                    inventoryService.processPaymentCompleted(eventId, orderId,
                            "product-1", 1, "t21-corr");
                    return null; // успех — резерв создан именно этим вызовом
                } catch (Throwable t) {
                    return t; // unique-конфликт (DataAccessException) — допустимо
                }
            }));
        }
        CompletableFuture.allOf(results.toArray(new CompletableFuture[0])).join();

        // ровно 1 резерв (unique (order_id, product_id) + бизнес-guard, задача 16)
        assertThat(reservationCountByOrder(pg, orderId))
                .as("заказ %s: ровно 1 резерв — 5 параллельных событий (разные "
                        + "eventIds) не создали дублей (задача 21: защита на уровне "
                        + "БД + business, а не consumer'а)", orderId)
                .isEqualTo(1);
        assertThat((String) Sql.one(pg.jdbcUrlFor("inventorydb"), pg.username(), pg.password(),
                        "SELECT status FROM reservations WHERE order_id = ?", orderId))
                .as("заказ %s: единственный резерв — RESERVED", orderId)
                .isEqualTo("RESERVED");

        // ровно 1 движение остатка (на количество 1)
        assertThat(stock(pg, "product-1", "available_quantity"))
                .as("товар product-1: available уменьшился ровно на 1 (одно "
                        + "движение, а не пять)", orderId)
                .isEqualTo(initialAvailable - 1);
        assertThat(stock(pg, "product-1", "reserved_quantity"))
                .as("товар product-1: reserved увеличился ровно на 1", orderId)
                .isEqualTo(initialReserved + 1);

        // ровно один вызов создал резерв (остальные — no-op или unique-конфликт)
        long successes = 0;
        UUID winnerEventId = null;
        for (int i = 0; i < eventIds.size(); i++) {
            if (results.get(i).join() == null) {
                successes++;
                winnerEventId = eventIds.get(i);
            }
        }
        assertThat(successes)
                .as("заказ %s: ровно один вызов создал резерв (остальные — "
                        + "no-op по бизнес-ключу или DataAccessException по unique)",
                        orderId)
                .isEqualTo(1);
        assertThat(markerCountByEvent(pg, winnerEventId))
                .as("заказ %s: у победителя (eventId %s) ровно 1 строка eventId в "
                        + "processed_events (inbox, задача 15)", orderId, winnerEventId)
                .isEqualTo(1);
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

    private static boolean lagIsZero(Admin admin, String group) {
        Long lag = KafkaOps.totalLag(admin, group, KafkaConstants.ORDERS_EVENTS_TOPIC);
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

    private static int markerCountByEvent(TestPostgres pg, UUID eventId) {
        return Sql.count(pg.jdbcUrlFor("inventorydb"), pg.username(), pg.password(),
                "SELECT count(*) FROM processed_events WHERE event_id = ?", eventId);
    }

    private static int stock(TestPostgres pg, String productId, String column) {
        return ((Number) Sql.one(pg.jdbcUrlFor("inventorydb"), pg.username(), pg.password(),
                "SELECT " + column + " FROM inventory_items WHERE product_id = ?", productId))
                .intValue();
    }
}
