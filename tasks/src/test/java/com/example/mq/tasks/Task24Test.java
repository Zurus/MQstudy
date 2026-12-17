package com.example.mq.tasks;

import com.example.mq.common.KafkaConstants;
import com.example.mq.order.OrderApplication;
import com.example.mq.payment.PaymentApplication;
import com.example.mq.tasks.test.KafkaOps;
import com.example.mq.tasks.test.Prom;
import com.example.mq.tasks.test.ServiceApps;
import com.example.mq.tasks.test.Sql;
import com.example.mq.tasks.test.TaskContainers;
import com.example.mq.tasks.test.TestKafkaBroker;
import com.example.mq.tasks.test.TestPostgres;
import com.example.mq.tasks.test.TestProps;
import com.example.mq.tasks.test.Wait;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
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
 * Задача 24 Metrics (docs/learning-map.md): mq.* в /actuator/prometheus.
 *
 * <p>Проверки — НАПРЯМУЮ (prometheus-эндпоинты живых сервисов + SQL):
 * <ul>
 *   <li>N=5 заказов → order-service: mq.producer.messages.sent
 *       {service=order-service} >= 5 (подтверждённые publisher'ом);</li>
 *   <li>payment-service: mq.consumer.messages.received /
 *       mq.consumer.processed{outcome=success} согласованы с БД
 *       (ровно 5 платёжей COMPLETED на 5 заказов);</li>
 *   <li>poison-запись (не-JSON, x-event-type=OrderCreated) →
 *       mq.dlq.events{topic=orders.events.dlt, reason=INVALID_JSON} > 0
 *       + запись в DLT (проверка напрямую).</li>
 * </ul>
 *
 * <p>Поднято: order-service (@SpringBootTest) + payment-service
 * (ServiceApps), Kafka + Postgres Testcontainers.
 */
@Disabled("Задача 24 Metrics: включите после выполнения (снять @Disabled — см. docs/learning-prompts.md)")
@Tag("task24")
@EnabledIf("com.example.mq.tasks.test.DockerCondition#isDockerAvailable")
@SpringBootTest(classes = OrderApplication.class,
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class Task24Test {

    static final int ORDERS = 5;

    static final ServiceApps APPS = new ServiceApps();
    static ConfigurableApplicationContext PAYMENT_APP;

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry registry) {
        TestProps.db(registry, TaskContainers.pg("orderdb", "test-postgres-init.sql"), "orderdb");
        TestProps.kafka(registry, TaskContainers.kafka());
    }

    @Autowired
    private TestRestTemplate rest; // к order-service (вход + prometheus)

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
    void nOrders_producerAndConsumerMetrics_consistentWithDb() {
        TestPostgres pg = TaskContainers.pg("orderdb", "test-postgres-init.sql");

        List<UUID> orderIds = new java.util.ArrayList<>();
        for (int i = 0; i < ORDERS; i++) {
            ResponseEntity<Map> created = rest.postForEntity("/api/orders",
                    orderRequest("t24-customer-" + i), Map.class);
            assertThat(created.getStatusCode().value())
                    .as("POST /api/orders должен вернуть 201 (получено: %s, тело: %s)",
                            created.getStatusCode().value(), created.getBody())
                    .isEqualTo(201);
            orderIds.add(UUID.fromString(String.valueOf(created.getBody().get("id"))));
        }

        // все 5 заказов оплачены (saga до PAID: задачи 10/15/17/18)
        Wait.untilTrue(Duration.ofSeconds(90), Duration.ofSeconds(1),
                () -> orderIds.stream().allMatch(id ->
                        "COMPLETED".equals(paymentStatus(pg, id))),
                "не все %d заказов стали COMPLETED: saga order->payment должна работать "
                        + "(задачи 10/15/17/18) — смотри логи сервисов", ORDERS);

        // order-service: producer-счётчик — опубликованные (подтверждённые) события
        String orderProm = rest.getForObject("/actuator/prometheus", String.class);
        double sent = Prom.sum(orderProm, "mq_producer_messages_sent_total",
                Map.of("service", "order-service"));
        assertThat(sent)
                .as("mq_producer_messages_sent_total{service=order-service} должен быть "
                        + ">= %d: каждый заказ публикует OrderCreated (задача 24: "
                        + "ProducerMetrics — счётчик mq.producer.messages.sent в "
                        + "Kafka-публичных publisher'ах order-service; заглушка) — "
                        + "факт: %.2f", ORDERS, sent)
                .isGreaterThanOrEqualTo(ORDERS);

        // payment-service: consumer-счётчики согласованы с БД
        String paymentProm = rest.getForObject(
                ServiceApps.baseUrl(PAYMENT_APP) + "/actuator/prometheus", String.class);
        double received = Prom.sum(paymentProm, "mq_consumer_messages_received_total",
                Map.of("service", "payment-service"));
        double processed = Prom.sum(paymentProm, "mq_consumer_processed_total",
                Map.of("service", "payment-service", "outcome", "success"));
        assertThat(received)
                .as("mq_consumer_messages_received_total{service=payment-service} должен "
                        + "быть >= %d: payment-service получил %d OrderCreated (задача 24: "
                        + "ConsumerMetrics в KafkaConsumerPipeline) — факт: %.2f",
                        ORDERS, ORDERS, received)
                .isGreaterThanOrEqualTo(ORDERS);
        assertThat(processed)
                .as("mq_consumer_processed_total{outcome=success} должно быть >= %d: "
                        + "обработано успешно = как платёжей COMPLETED в БД (задача 24: "
                        + "ConsumerMetrics.processed c тегом outcome) — факт: %.2f",
                        ORDERS, processed)
                .isGreaterThanOrEqualTo(ORDERS);

        // согласованность с БД: ровно N платёжей по этим заказам
        int paid = 0;
        for (UUID id : orderIds) {
            paid += paymentCount(pg, id);
        }
        assertThat(paid)
                .as("ровно по 1 платежу на заказ (БД — источник правды)")
                .isEqualTo(ORDERS);
    }

    @Test
    void poisonMessage_incrementsDlqCounter() {
        TestKafkaBroker kafka = TaskContainers.kafka();
        String bootstrap = kafka.bootstrapServers();

        // poison: не-JSON в orders.events с заголовком x-event-type=OrderCreated
        try (Producer<String, String> producer = new KafkaProducer<>(Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap,
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.ACKS_CONFIG, "all"))) {
            KafkaOps.send(producer, KafkaConstants.ORDERS_EVENTS_TOPIC,
                    "t24-poison-key", "{{{not-json",
                    Map.of(KafkaConstants.EVENT_TYPE_HEADER,
                            KafkaConstants.EVENT_ORDER_CREATED));
        }

        // 1) напрямую: запись в DLT (pipeline задачи 14)
        try (KafkaConsumer<String, String> dlt = KafkaOps.consumer(
                bootstrap, "task24-dlt-" + UUID.randomUUID())) {
            var dead = KafkaOps.awaitRecord(dlt, KafkaConstants.ORDERS_EVENTS_DLT,
                    Duration.ofSeconds(30),
                    r -> "t24-poison-key".equals(r.key()));
            assertThat(dead)
                    .as("poison-запись (не-JSON) должна уйти в DLT orders.events.dlt "
                            + "(задача 14: INVALID_JSON) — смотри логи payment-service")
                    .isNotNull();
            assertThat(KafkaOps.header(dead, KafkaConstants.DL_REASON_HEADER))
                    .as("причина в DLT (факт: %s)",
                            KafkaOps.header(dead, KafkaConstants.DL_REASON_HEADER))
                    .isEqualTo("INVALID_JSON");
        }

        // 2) метрика: DLQ-счётчик > 0
        Wait.untilTrue(Duration.ofSeconds(30), Duration.ofMillis(500),
                () -> Prom.sum(rest.getForObject(
                                ServiceApps.baseUrl(PAYMENT_APP) + "/actuator/prometheus",
                                String.class),
                        "mq_dlq_events_total", Map.of()) > 0,
                "mq_dlq_events_total (payment-service) должно быть > 0 после "
                        + "poison-записи (задача 24: DlqMetrics — счётчик mq.dlq.events "
                        + "с тегами topic/reason в pipeline DLT)");
    }

    // ============================ ХЕЛПЕРЫ ============================

    private static Map<String, Object> orderRequest(String customerId) {
        return Map.of("customerId", customerId, "amount", new BigDecimal("100.00"),
                "productId", "product-1", "quantity", 1);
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
