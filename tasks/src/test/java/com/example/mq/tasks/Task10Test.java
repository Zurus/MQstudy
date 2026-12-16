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
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Задача 10 KafkaFirstMessage (docs/learning-map.md): первое сообщение на
 * Kafka — полный путь order-service → orders.events → payment-service.
 *
 * <p>Проверки — НАПРЯМУЮ (не через REST сервисов):
 * <ul>
 *   <li>«голый» Kafka-consumer: запись в orders.events с key=orderId и
 *       заголовком x-event-type=OrderCreated;</li>
 *   <li>SQL (paymentdb): платёж COMPLETED, ровно 1 на заказ.</li>
 * </ul>
 *
 * <p>REST используется только как вход (POST /api/orders).
 *
 * <p>Поднято: order-service (@SpringBootTest, Kafka-режим) + payment-service
 * (ServiceApps, Kafka-режим), общий Kafka (Testcontainers) + Postgres.
 */
@Disabled("Задача 10 KafkaFirstMessage: включите после выполнения (снять @Disabled — см. docs/learning-prompts.md)")
@Tag("task10")
@EnabledIf("com.example.mq.tasks.test.DockerCondition#isDockerAvailable")
@SpringBootTest(classes = OrderApplication.class,
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class Task10Test {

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
    void firstMessage_orderCreatedInOrdersEvents_paymentCompleted() {
        TestPostgres pg = TaskContainers.pg("orderdb", "test-postgres-init.sql");
        TestKafkaBroker kafka = TaskContainers.kafka();

        // Вход: REST order-service
        ResponseEntity<Map> created = rest.postForEntity("/api/orders",
                orderRequest("t10-customer", new BigDecimal("100.00")), Map.class);
        assertThat(created.getStatusCode().value())
                .as("POST /api/orders должен вернуть 201 (получено: %s, тело: %s). "
                        + "В Kafka-режиме OrderCreated должен опубликоваться в orders.events — "
                        + "смотри логи order-service: «задача 10» = KafkaOrderEventPublisher — "
                        + "заглушка (key=orderId, заголовок x-event-type, acks=all); "
                        + "«задача 17» = OutboxOrderEventPublisher — заглушка "
                        + "(событие не публикуется вовсе)",
                        created.getStatusCode().value(), created.getBody())
                .isEqualTo(201);
        UUID orderId = UUID.fromString(String.valueOf(created.getBody().get("id")));

        // НАПРЯМУЮ («голый» Kafka-consumer): запись в orders.events, key=orderId
        try (KafkaConsumer<String, String> reader = KafkaOps.consumer(
                kafka.bootstrapServers(), "task10-verify-" + UUID.randomUUID())) {
            ConsumerRecord<String, String> record = KafkaOps.awaitRecord(reader,
                    KafkaConstants.ORDERS_EVENTS_TOPIC, Duration.ofSeconds(30),
                    r -> orderId.equals(r.key()));
            assertThat(record)
                    .as("в теме orders.events нет записи с key=orderId (%s). "
                            + "Кafka-publisher order-service должен писать OrderCreated "
                            + "с key=orderId (задача 10: KafkaOrderEventPublisher — заглушка) — "
                            + "смотри логи order-service", orderId)
                    .isNotNull();
            assertThat(KafkaOps.header(record, KafkaConstants.EVENT_TYPE_HEADER))
                    .as("заголовок x-event-type должен быть OrderCreated (факт: %s)",
                            KafkaOps.header(record, KafkaConstants.EVENT_TYPE_HEADER))
                    .isEqualTo(KafkaConstants.EVENT_ORDER_CREATED);
        }

        // НАПРЯМУЮ (SQL paymentdb): платёж COMPLETED, ровно 1
        Wait.untilTrue(Duration.ofSeconds(30), Duration.ofMillis(500),
                () -> "COMPLETED".equals(paymentStatus(pg, orderId)),
                "платёж так и не стал COMPLETED (SQL paymentdb): запись OrderCreated "
                        + "должна обработать payment-service (KafkaOrdersEventsListener — "
                        + "задача 10: @KafkaListener на orders.events, group payments-group) — "
                        + "смотри логи payment-service");
        assertThat(paymentCount(pg, orderId))
                .as("ровно 1 платёж на заказ").isEqualTo(1);
    }

    private static String paymentStatus(TestPostgres pg, UUID orderId) {
        return (String) Sql.one(pg.jdbcUrlFor("paymentdb"), pg.username(), pg.password(),
                "SELECT status FROM payments WHERE order_id = ?", orderId);
    }

    private static int paymentCount(TestPostgres pg, UUID orderId) {
        return Sql.count(pg.jdbcUrlFor("paymentdb"), pg.username(), pg.password(),
                "SELECT count(*) FROM payments WHERE order_id = ?", orderId);
    }

    private static Map<String, Object> orderRequest(String customerId, BigDecimal amount) {
        return Map.of("customerId", customerId, "amount", amount,
                "productId", "product-1", "quantity", 1);
    }
}
