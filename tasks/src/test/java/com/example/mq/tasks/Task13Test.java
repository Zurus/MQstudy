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
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.common.TopicPartition;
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
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Задача 13 KafkaOffset (docs/learning-map.md): committed offsets —
 * consumer возобновляется с последнего закоммиченного offset после сбоя,
 * без потерь и дублей.
 *
 * <p>Сценарий (как в эталоне, recovery 8F.1 — «остановка listener'а =
 * аналог упавшего процесса»):
 * <ol>
 *   <li>базовый заказ A обработан (offset закоммичен);</li>
 *   <li>listener (group payments-group) ОСТАНОВЛЕН — запись заказа B
 *       копится в orders.events (lag), платёж не создан;</li>
 *   <li>listener запущен — consumer продолжает с закоммиченного offset:
 *       B обработан (no loss), A НЕ перепрочитан (no dups), lag 0;</li>
 *   <li>Admin listConsumerGroupOffsets — committed == end (корректные
 *       offsets).</li>
 * </ol>
 *
 * <p>Для остановки/рестарта используется {@link KafkaListenerEndpointRegistry}
 * из контекста payment-service (ServiceApps): контейнер listener'а
 * останавливается/запускается, consumer group и broker живут.
 */
@Disabled("Задача 13 KafkaOffset: включите после выполнения (снять @Disabled — см. docs/learning-prompts.md)")
@Tag("task13")
@EnabledIf("com.example.mq.tasks.test.DockerCondition#isDockerAvailable")
@SpringBootTest(classes = OrderApplication.class,
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class Task13Test {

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
        // быстрый bounded retry — как в эталоне recovery-тестов
        PAYMENT_APP = APPS.start(PaymentApplication.class,
                TestProps.dbAndKafkaArgs(pg, "paymentdb", kafka,
                        "--app.mq.retry.backoff-base=100ms",
                        "--app.mq.retry.max-retries=2"));
    }

    @AfterAll
    static void tearDown() {
        APPS.close();
        TaskContainers.close();
    }

    @Test
    void listenerRestart_noLossNoDuplicates_committedOffsets() throws Exception {
        TestPostgres pg = TaskContainers.pg("orderdb", "test-postgres-init.sql");
        TestKafkaBroker kafka = TaskContainers.kafka();
        String bootstrap = kafka.bootstrapServers();

        // 1) базовый заказ A: listener работает, платёж COMPLETED
        UUID orderIdA = createOrder();
        Wait.untilTrue(Duration.ofSeconds(30), Duration.ofMillis(500),
                () -> "COMPLETED".equals(paymentStatus(pg, orderIdA)),
                "базовый платёж (заказ %s) так и не стал COMPLETED: payment-service "
                        + "должен потреблять orders.events (задачи 10-12) — смотри логи "
                        + "payment-service", orderIdA);

        // 2) останавливаем listener (аналог упавшего процесса)
        MessageListenerContainer container = containerForGroup(
                KafkaConstants.PAYMENTS_CONSUMER_GROUP);
        container.stop();
        UUID orderIdB = createOrder();
        try {
            // consumer мёртв: запись копится в теме (lag >= 1), платёж не создан
            try (Admin admin = KafkaOps.admin(bootstrap)) {
                Wait.untilTrue(Duration.ofSeconds(20), Duration.ofMillis(500),
                        () -> lag(admin) >= 1,
                        "после остановки consumer'а запись заказа %s должна копиться в "
                                + "orders.events (lag >= 1, факт: %s)", orderIdB,
                        lag(admin));
            }
            Thread.sleep(1500);
            assertThat(paymentStatus(pg, orderIdB))
                    .as("consumer остановлен — платёж по заказу %s ещё не создан "
                            + "(обработан ничего не должно)", orderIdB)
                    .isNull();
        } finally {
            container.start(); // 3) рестарт consumer'а
        }

        // 4) no loss: B обработан; no dups: A не перепрочитан
        Wait.untilTrue(Duration.ofSeconds(30), Duration.ofMillis(500),
                () -> "COMPLETED".equals(paymentStatus(pg, orderIdB)),
                "после рестарта consumer не обработал накопленную запись заказа %s "
                        + "(no loss): consumer должен продолжить с закоммиченного offset "
                        + "(задача 13: enable.auto.commit=false, AckMode.MANUAL, ack после "
                        + "обработки) — смотри логи payment-service", orderIdB);
        assertThat(paymentCount(pg, orderIdB))
                .as("ровно 1 платёж по заказу %s (без дублей)", orderIdB)
                .isEqualTo(1);
        assertThat(paymentCount(pg, orderIdA))
                .as("заказ %s не должен быть перепрочитан: consumer возобновился с "
                        + "закоммиченного offset, а не с начала темы (no dups)", orderIdA)
                .isEqualTo(1);

        // 5) listConsumerGroupOffsets — корректные offsets (committed == end, lag 0)
        try (Admin admin = KafkaOps.admin(bootstrap)) {
            Wait.untilTrue(Duration.ofSeconds(30), Duration.ofMillis(500),
                    () -> lag(admin) == 0,
                    "lag orders.events не вернулся к 0 (factual: %s): committed offsets "
                            + "группы %s должны догнать end offsets (listConsumerGroupOffsets)",
                    lag(admin), KafkaConstants.PAYMENTS_CONSUMER_GROUP);
            Map<TopicPartition, Long> committed = KafkaOps.committedOffsets(
                    admin, KafkaConstants.PAYMENTS_CONSUMER_GROUP,
                    KafkaConstants.ORDERS_EVENTS_TOPIC);
            Map<TopicPartition, Long> expected = new HashMap<>(
                    KafkaOps.endOffsets(admin, KafkaConstants.ORDERS_EVENTS_TOPIC));
            assertThat(committed)
                    .as("committed offsets == end offsets по всем партициям "
                            + "(committed: %s, end: %s)", committed, expected)
                    .isEqualTo(expected);
        }
    }

    private UUID createOrder() {
        ResponseEntity<Map> created = rest.postForEntity("/api/orders",
                orderRequest("t13-customer-" + UUID.randomUUID(), new BigDecimal("100.00")),
                Map.class);
        assertThat(created.getStatusCode().value())
                .as("POST /api/orders должен вернуть 201 (получено: %s, тело: %s)",
                        created.getStatusCode().value(), created.getBody())
                .isEqualTo(201);
        return UUID.fromString(String.valueOf(created.getBody().get("id")));
    }

    /** Listener-контейнер payment-service с указанным groupId (задача 12: payments-group). */
    private static MessageListenerContainer containerForGroup(String groupId) {
        KafkaListenerEndpointRegistry registry =
                PAYMENT_APP.getBean(KafkaListenerEndpointRegistry.class);
        return registry.getListenerContainers().stream()
                .filter(c -> groupId.equals(c.getGroupId()))
                .findFirst()
                .orElseThrow(() -> new AssertionError(
                        "в payment-service нет listener-контейнера с groupId=" + groupId +
                                " (@KafkaListener на orders.events с group payments-group — "
                                + "задача 12; без @EnableKafka @KafkaListener не работает — "
                                + "задача 10)"));
    }

    private static long lag(Admin admin) {
        Long lag = KafkaOps.totalLag(admin, KafkaConstants.PAYMENTS_CONSUMER_GROUP,
                KafkaConstants.ORDERS_EVENTS_TOPIC);
        return lag == null ? -1 : lag;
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
