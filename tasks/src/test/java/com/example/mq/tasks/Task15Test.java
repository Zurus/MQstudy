package com.example.mq.tasks;

import com.example.mq.common.EventEnvelopeCodec;
import com.example.mq.common.KafkaConstants;
import com.example.mq.common.OrderCreatedEvent;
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
 * Задача 15 IdempotentConsumer (docs/learning-map.md): eventId-маркеры —
 * техническая идемпотентность consumer'ов (повтор того же eventId не
 * перерабатывается: нет второго платёжа/OrderPaid, нет дубля события).
 *
 * <p>Сценарии (проверки — НАПРЯМУЮ через Kafka/SQL):
 * <ol>
 *   <li>OrderCreated ×2 (одинаковые записи, тот же eventId) →
 *       payment-service: ровно 1 платёж COMPLETED, ровно 1 строка в
 *       processed_order_events, ровно 1 PaymentCompleted в payments.events;</li>
 *   <li>повтор ОРИГИНАЛЬНОЙ записи PaymentCompleted (те же байты, тот же
 *       eventId) → order-service: заказ PAID, ровно 1 OrderPaid в
 *       orders.events, ровно 1 строка в processed_payment_events.</li>
 * </ol>
 *
 * <p>Поднято: order-service (@SpringBootTest, Kafka-режим) +
 * payment-service (ServiceApps, Kafka-режим); общий Kafka + Postgres
 * (orderdb + paymentdb). Входа через REST нет — события кидаем напрямую
 * в Kafka (задача 15 проверяет именно consumer'ов).
 */
@Disabled("Задача 15 IdempotentConsumer: включите после выполнения (снять @Disabled — см. docs/learning-prompts.md)")
@Tag("task15")
@EnabledIf("com.example.mq.tasks.test.DockerCondition#isDockerAvailable")
@SpringBootTest(classes = OrderApplication.class,
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class Task15Test {

    static final ServiceApps APPS = new ServiceApps();
    static ConfigurableApplicationContext PAYMENT_APP;

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry registry) {
        TestProps.db(registry, TaskContainers.pg("orderdb", "test-postgres-init.sql"), "orderdb");
        TestProps.kafka(registry, TaskContainers.kafka());
    }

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
    void orderCreatedRedelivered_sameEventId_onePayment_oneMarker_oneEvent() {
        TestPostgres pg = TaskContainers.pg("orderdb", "test-postgres-init.sql");
        TestKafkaBroker kafka = TaskContainers.kafka();
        String bootstrap = kafka.bootstrapServers();
        EventEnvelopeCodec codec = new EventEnvelopeCodec(EventEnvelopeCodec.defaultMapper());

        UUID orderId = UUID.randomUUID();
        OrderCreatedEvent event = OrderCreatedEvent.forOrder(orderId, "t15-customer",
                new BigDecimal("100.00"), "t15-corr");
        String json = encode(codec, KafkaConstants.EVENT_ORDER_CREATED, event);

        try (Admin admin = KafkaOps.admin(bootstrap);
             Producer<String, String> producer = KafkaOps.producer(bootstrap)) {

            // redelivery: одна и та же запись (тот же eventId) — дважды
            KafkaOps.send(producer, KafkaConstants.ORDERS_EVENTS_TOPIC, orderId.toString(), json);
            KafkaOps.send(producer, KafkaConstants.ORDERS_EVENTS_TOPIC, orderId.toString(), json);

            Wait.untilTrue(Duration.ofSeconds(60), Duration.ofMillis(500),
                    () -> "COMPLETED".equals(paymentStatus(pg, orderId)),
                    "заказ %s: платёж не стал COMPLETED — payment-service должен "
                            + "обработать OrderCreated из orders.events (задача 10: "
                            + "listener; задача 15: маркер eventId в "
                            + "processed_order_events) — смотри логи payment-service",
                    orderId);
            // обе записи (оригинал + дубль) прочитаны и ack'нуты — дубль не завис в retry
            Wait.untilTrue(Duration.ofSeconds(30), Duration.ofMillis(500),
                    () -> lagIsZero(admin, KafkaConstants.PAYMENTS_CONSUMER_GROUP,
                            KafkaConstants.ORDERS_EVENTS_TOPIC),
                    "заказ %s: lag группы %s по orders.events не стал 0 — дубль eventId "
                            + "должен быть прочитан и пропущен по маркеру (задача 15)",
                    orderId, KafkaConstants.PAYMENTS_CONSUMER_GROUP);

            assertThat(paymentCount(pg, orderId))
                    .as("заказ %s: ровно 1 платёж — дубль eventId не создал второго "
                            + "(задача 15: маркер processed_order_events)", orderId)
                    .isEqualTo(1);
            assertThat(markerPaymentDbCount(pg, orderId))
                    .as("заказ %s: ровно 1 строка в processed_order_events — eventId "
                            + "обработан один раз (задача 15: техническая идемпотентность)",
                            orderId)
                    .isEqualTo(1);
            assertThat(countByType(readSettled(bootstrap, KafkaConstants.PAYMENTS_EVENTS_TOPIC,
                            "task15-paycount-" + UUID.randomUUID()),
                    orderId, KafkaConstants.EVENT_PAYMENT_COMPLETED))
                    .as("заказ %s: ровно 1 PaymentCompleted в payments.events — дубль "
                            + "не опубликовал второго (задача 15)", orderId)
                    .isEqualTo(1);
        }
    }

    @Test
    void paymentCompletedRedelivered_sameEventId_orderPaidOnce_oneMarker_oneEvent() {
        TestPostgres pg = TaskContainers.pg("orderdb", "test-postgres-init.sql");
        TestKafkaBroker kafka = TaskContainers.kafka();
        String bootstrap = kafka.bootstrapServers();
        EventEnvelopeCodec codec = new EventEnvelopeCodec(EventEnvelopeCodec.defaultMapper());

        UUID orderId = UUID.randomUUID();
        OrderCreatedEvent created = OrderCreatedEvent.forOrder(orderId, "t15-customer-2",
                new BigDecimal("50.00"), "t15-corr-2");
        String createJson = encode(codec, KafkaConstants.EVENT_ORDER_CREATED, created);

        try (Admin admin = KafkaOps.admin(bootstrap);
             Producer<String, String> producer = KafkaOps.producer(bootstrap);
             KafkaConsumer<String, String> pcReader = KafkaOps.consumer(
                     bootstrap, "task15-pc-" + UUID.randomUUID())) {

            // 1) «мирный» путь: 1 OrderCreated -> платёж COMPLETED -> заказ PAID
            KafkaOps.send(producer, KafkaConstants.ORDERS_EVENTS_TOPIC, orderId.toString(), createJson);
            Wait.untilTrue(Duration.ofSeconds(60), Duration.ofMillis(500),
                    () -> "PAID".equals(orderStatus(pg, orderId)),
                    "заказ %s: статус не стал PAID — нужен полный путь "
                            + "OrderCreated -> платёж COMPLETED -> PaymentCompleted -> "
                            + "order-service PAID (задачи 10/15) — смотри логи сервисов",
                    orderId);

            // 2) повторяем ОРИГИНАЛЬНУЮ запись PaymentCompleted (те же байты,
            //    тот же eventId) — два раза
            ConsumerRecord<String, String> original = KafkaOps.awaitRecord(pcReader,
                    KafkaConstants.PAYMENTS_EVENTS_TOPIC, Duration.ofSeconds(30),
                    r -> orderId.equals(r.key())
                            && KafkaConstants.EVENT_PAYMENT_COMPLETED
                            .equals(KafkaOps.header(r, KafkaConstants.EVENT_TYPE_HEADER)));
            assertThat(original)
                    .as("заказ %s: в payments.events должен быть оригинальный "
                            + "PaymentCompleted (задача 10) — смотри логи "
                            + "payment-service", orderId)
                    .isNotNull();
            KafkaOps.send(producer, KafkaConstants.PAYMENTS_EVENTS_TOPIC,
                    original.key(), original.value());
            KafkaOps.send(producer, KafkaConstants.PAYMENTS_EVENTS_TOPIC,
                    original.key(), original.value());

            // дубли прочитаны и пропущены (ack) — нет зависших retry
            Wait.untilTrue(Duration.ofSeconds(30), Duration.ofMillis(500),
                    () -> lagIsZero(admin, KafkaConstants.ORDERS_CONSUMER_GROUP,
                            KafkaConstants.PAYMENTS_EVENTS_TOPIC),
                    "заказ %s: lag группы %s по payments.events не стал 0 — дубли "
                            + "PaymentCompleted (тот же eventId) должны быть прочитаны "
                            + "и пропущены по маркеру (задача 15)",
                    orderId, KafkaConstants.ORDERS_CONSUMER_GROUP);

            assertThat(orderStatus(pg, orderId))
                    .as("заказ %s: статус остаётся PAID (без «переплаты»)", orderId)
                    .isEqualTo("PAID");
            assertThat(markerOrderDbCount(pg, orderId))
                    .as("заказ %s: ровно 1 строка eventId в processed_payment_events — "
                            + "дубли не добавили маркеров (задача 15)", orderId)
                    .isEqualTo(1);
            assertThat(countByType(readSettled(bootstrap, KafkaConstants.ORDERS_EVENTS_TOPIC,
                            "task15-ordcount-" + UUID.randomUUID()),
                    orderId, KafkaConstants.EVENT_ORDER_PAID))
                    .as("заказ %s: ровно 1 OrderPaid в orders.events — дубль eventId "
                            + "не опубликовал второго (задача 15)", orderId)
                    .isEqualTo(1);
        }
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

    private static boolean lagIsZero(Admin admin, String group, String topic) {
        Long lag = KafkaOps.totalLag(admin, group, topic);
        return lag != null && lag == 0;
    }

    private static String paymentStatus(TestPostgres pg, UUID orderId) {
        return (String) Sql.one(pg.jdbcUrlFor("paymentdb"), pg.username(), pg.password(),
                "SELECT status FROM payments WHERE order_id = ?", orderId);
    }

    private static int paymentCount(TestPostgres pg, UUID orderId) {
        return Sql.count(pg.jdbcUrlFor("paymentdb"), pg.username(), pg.password(),
                "SELECT count(*) FROM payments WHERE order_id = ?", orderId);
    }

    /** Маркеры OrderCreated в paymentdb (таблица processed_order_events). */
    private static int markerPaymentDbCount(TestPostgres pg, UUID orderId) {
        return Sql.count(pg.jdbcUrlFor("paymentdb"), pg.username(), pg.password(),
                "SELECT count(*) FROM processed_order_events WHERE order_id = ?", orderId);
    }

    /** Маркеры PaymentCompleted в orderdb (таблица processed_payment_events). */
    private static int markerOrderDbCount(TestPostgres pg, UUID orderId) {
        return Sql.count(pg.jdbcUrlFor("orderdb"), pg.username(), pg.password(),
                "SELECT count(*) FROM processed_payment_events WHERE order_id = ?", orderId);
    }

    private static String orderStatus(TestPostgres pg, UUID orderId) {
        return (String) Sql.one(pg.jdbcUrlFor("orderdb"), pg.username(), pg.password(),
                "SELECT status FROM orders WHERE id = ?", orderId);
    }
}
