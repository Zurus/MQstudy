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
import org.apache.kafka.common.ConsumerGroupState;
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
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Задача 12 KafkaConsumerGroup (docs/learning-map.md): payment-service
 * потребляет orders.events в consumer group payments-group.
 *
 * <p>Проверки — НАПРЯМУЮ:
 * <ul>
 *   <li>SQL (paymentdb): 3 заказа → 3 платежа COMPLETED, ровно 1 на заказ
 *       (группа съела всё, без дублей);</li>
 *   <li>Admin describeConsumerGroups: payments-group в статусе STABLE,
 *       assignment покрывает ВСЕ партиции темы;</li>
 *   <li>Admin listConsumerGroupOffsets: committed offsets == end offsets
 *       (lag 0, без потерь).</li>
 * </ul>
 */
@Disabled("Задача 12 KafkaConsumerGroup: включите после выполнения (снять @Disabled — см. docs/learning-prompts.md)")
@Tag("task12")
@EnabledIf("com.example.mq.tasks.test.DockerCondition#isDockerAvailable")
@SpringBootTest(classes = OrderApplication.class,
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class Task12Test {

    static final ServiceApps APPS = new ServiceApps();
    static ConfigurableApplicationContext PAYMENT_APP;
    static final int ORDERS = 3;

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
    void consumerGroup_threeOrdersThreePayments_stableAssignmentOffsets() {
        TestPostgres pg = TaskContainers.pg("orderdb", "test-postgres-init.sql");
        TestKafkaBroker kafka = TaskContainers.kafka();
        String bootstrap = kafka.bootstrapServers();

        // 3 заказа → 3 платежа (группа съела всё, без дублей)
        List<UUID> orderIds = List.of(UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID());
        for (int i = 0; i < ORDERS; i++) {
            UUID orderId = orderIds.get(i);
            ResponseEntity<Map> created = rest.postForEntity("/api/orders",
                    orderRequest("t12-customer-" + i, new BigDecimal("100.00")), Map.class);
            assertThat(created.getStatusCode().value())
                    .as("POST /api/orders №%s: должен вернуть 201 (получено: %s, тело: %s)",
                            i, created.getStatusCode().value(), created.getBody())
                    .isEqualTo(201);
            Wait.untilTrue(Duration.ofSeconds(30), Duration.ofMillis(500),
                    () -> "COMPLETED".equals(paymentStatus(pg, orderId)),
                    "платёж по заказу %s так и не стал COMPLETED (SQL paymentdb): "
                            + "payment-service должен потреблять orders.events в группе "
                            + "payments-group (@KafkaListener, задача 12) — смотри логи "
                            + "payment-service", orderId);
            assertThat(paymentCount(pg, orderId))
                    .as("ровно 1 платёж на заказ %s (группа без дублей)", orderId)
                    .isEqualTo(1);
        }

        try (Admin admin = KafkaOps.admin(bootstrap)) {
            // payments-group в статусе STABLE (consumer активен)
            Wait.untilTrue(Duration.ofSeconds(30), Duration.ofMillis(500),
                    () -> ConsumerGroupState.STABLE ==
                            KafkaOps.groupState(admin, KafkaConstants.PAYMENTS_CONSUMER_GROUP),
                    "consumer group %s не в статусе STABLE (факт: %s): payment-service "
                            + "должен потреблять orders.events с groupId=%s "
                            + "(@KafkaListener, задача 12) — смотри логи payment-service",
                    KafkaConstants.PAYMENTS_CONSUMER_GROUP,
                    KafkaOps.groupState(admin, KafkaConstants.PAYMENTS_CONSUMER_GROUP),
                    KafkaConstants.PAYMENTS_CONSUMER_GROUP);

            // assignment покрывает ВСЕ партиции темы
            Map<String, Set<TopicPartition>> assignments =
                    KafkaOps.memberAssignments(admin, KafkaConstants.PAYMENTS_CONSUMER_GROUP);
            Set<TopicPartition> assigned = new HashSet<>();
            assignments.values().forEach(assigned::addAll);
            Map<TopicPartition, Long> end = KafkaOps.endOffsets(admin, KafkaConstants.ORDERS_EVENTS_TOPIC);
            Set<TopicPartition> all = end.keySet();
            assertThat(assigned)
                    .as("assignment группы %s должен покрывать ВСЕ партиции orders.events "
                            + "(назначено: %s, партиций в теме: %s)",
                            KafkaConstants.PAYMENTS_CONSUMER_GROUP, assigned, all)
                    .containsAll(all);

            // offsets закоммичены: committed == end (lag 0, без потерь)
            Wait.untilTrue(Duration.ofSeconds(30), Duration.ofMillis(500),
                    () -> KafkaOps.totalLag(admin, KafkaConstants.PAYMENTS_CONSUMER_GROUP,
                            KafkaConstants.ORDERS_EVENTS_TOPIC) == 0,
                    "committed offsets группы %s не догнали end offsets (lag != 0): "
                            + "consumer должен коммитить offsets после обработки "
                            + "(задача 13: enable.auto.commit=false, AckMode.MANUAL, ack после "
                            + "обработки)",
                    KafkaConstants.PAYMENTS_CONSUMER_GROUP);
            Map<TopicPartition, Long> committed = KafkaOps.committedOffsets(
                    admin, KafkaConstants.PAYMENTS_CONSUMER_GROUP, KafkaConstants.ORDERS_EVENTS_TOPIC);
            Map<TopicPartition, Long> expected = new HashMap<>(end);
            assertThat(committed)
                    .as("listConsumerGroupOffsets: committed == end по всем партициям "
                            + "(committed: %s, end: %s)", committed, expected)
                    .isEqualTo(expected);
        }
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
