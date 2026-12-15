package com.example.mq.tasks;

import com.example.mq.audit.AuditApplication;
import com.example.mq.common.RabbitConstants;
import com.example.mq.inventory.InventoryApplication;
import com.example.mq.notification.NotificationApplication;
import com.example.mq.order.OrderApplication;
import com.example.mq.payment.PaymentApplication;
import com.example.mq.tasks.test.Amqp;
import com.example.mq.tasks.test.ServiceApps;
import com.example.mq.tasks.test.Sql;
import com.example.mq.tasks.test.TaskContainers;
import com.example.mq.tasks.test.TestPostgres;
import com.example.mq.tasks.test.TestProps;
import com.example.mq.tasks.test.TestRabbitBroker;
import com.example.mq.tasks.test.Wait;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIf;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.http.ResponseEntity;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Задача 03 RabbitPaymentFlow (docs/learning-map.md) — полный Rabbit E2E:
 * POST /api/orders → OrderCreated → payment COMPLETED + PaymentCompleted
 * → order PAID + OrderPaid → inventory RESERVED → notifications (2 события
 * в 1 очереди) → audit (копии всех событий через fanout).
 *
 * <p>Поднято 5 живых контекстов (order — @SpringBootTest, остальные —
 * ServiceApps), 4 базы (test-postgres-init.sql). Все проверки — НАПРЯМУЮ:
 * SQL по БД, глубины очередей (AMQP), NotificationLog через REST
 * notification-service, audit_entries через SQL.
 */
@Disabled("Задача 03 RabbitPaymentFlow: включите после выполнения задач 01-02 "
        + "(снять @Disabled, перенести @Tag(\"current\") — см. docs/learning-prompts.md)")
@Tag("task03")
@EnabledIf("com.example.mq.tasks.test.DockerCondition#isDockerAvailable")
@SpringBootTest(classes = OrderApplication.class,
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class Task03Test {

    private static final ServiceApps APPS = new ServiceApps();
    private static ConfigurableApplicationContext NOTIFICATION_APP;

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry registry) {
        TestProps.db(registry, TaskContainers.pg("orderdb", "test-postgres-init.sql"), "orderdb");
        TestProps.rabbit(registry, TaskContainers.rabbit());
    }

    @Autowired
    private TestRestTemplate rest; // к order-service (вход)

    @BeforeAll
    static void startFullStack() {
        TestPostgres pg = TaskContainers.pg("orderdb", "test-postgres-init.sql");
        TestRabbitBroker rb = TaskContainers.rabbit();
        APPS.start(PaymentApplication.class, TestProps.dbAndRabbitArgs(pg, "paymentdb", rb));
        APPS.start(InventoryApplication.class, TestProps.dbAndRabbitArgs(pg, "inventorydb", rb));
        NOTIFICATION_APP =
                APPS.start(NotificationApplication.class, TestProps.rabbitArgs(rb));
        APPS.start(AuditApplication.class, TestProps.dbAndRabbitArgs(pg, "auditdb", rb));
    }

    @AfterAll
    static void tearDown() {
        APPS.close();
        TaskContainers.close();
    }

    @Test
    void fullFlow_orderPaid_paymentCompleted_reservationNotificationsAudit() {
        TestPostgres pg = TaskContainers.pg("orderdb", "test-postgres-init.sql");
        TestRabbitBroker rb = TaskContainers.rabbit();
        RabbitTemplate rabbit = Amqp.template(rb);

        // Вход: REST order-service
        ResponseEntity<Map> created = rest.postForEntity("/api/orders",
                orderRequest("t03-customer", new BigDecimal("100.00")), Map.class);
        assertThat(created.getStatusCode().value())
                .as("POST /api/orders должен вернуть 201 (тело: %s)", created.getBody())
                .isEqualTo(201);
        String orderId = String.valueOf(created.getBody().get("id"));
        UUID orderIdU = UUID.fromString(orderId);

        // 1) НАПРЯМУЮ (SQL): payment COMPLETED
        Wait.untilTrue(Duration.ofSeconds(30), Duration.ofMillis(500),
                () -> "COMPLETED".equals(paymentStatus(pg, orderIdU)),
                "платёж так и не стал COMPLETED (SQL paymentdb). "
                        + "Поток: OrderCreated (очередь payments.order-created) -> "
                        + "OrderCreatedListener (payment) -> PaymentCompleted -> "
                        + "PaymentCompletedListener (order). Посмотрите логи "
                        + "payment-service: «задача 01/03» = listener ещё заглушка");
        assertThat(Sql.count(pg.jdbcUrlFor("paymentdb"), pg.username(), pg.password(),
                "SELECT count(*) FROM payments WHERE order_id = ?", orderIdU))
                .as("ровно 1 платёж на заказ")
                .isEqualTo(1);

        // 2) НАПРЯМУЮ (SQL): order PAID (PaymentCompleted дошёл до order)
        Wait.untilTrue(Duration.ofSeconds(15), Duration.ofMillis(250),
                () -> "PAID".equals((String) Sql.one(pg.jdbcUrl(), pg.username(), pg.password(),
                        "SELECT status FROM orders WHERE id = ?", orderIdU)),
                "статус заказа в orderdb не стал PAID: PaymentCompleted должен "
                        + "дойти до order-service (очередь orders.payment-completed, "
                        + "listener — задача 03)");

        // 3) НАПРЯМУЮ (SQL): резерв RESERVED (reservations.id = orderId)
        Wait.untilTrue(Duration.ofSeconds(15), Duration.ofMillis(250),
                () -> "RESERVED".equals((String) Sql.one(pg.jdbcUrlFor("inventorydb"),
                        pg.username(), pg.password(),
                        "SELECT status FROM reservations WHERE id = ?", orderIdU)),
                "резерв товара (inventorydb) не стал RESERVED: OrderPaid должен "
                        + "дойти до inventory-service (listener — задача 03)");

        // 4) НАПРЯМУЮ (AMQP): очереди потреблены
        Wait.untilTrue(Duration.ofSeconds(10), Duration.ofMillis(250),
                () -> Amqp.depth(rabbit, RabbitConstants.ORDER_CREATED_QUEUE) == 0,
                "очередь payments.order-created не опустела");
        Wait.untilTrue(Duration.ofSeconds(10), Duration.ofMillis(250),
                () -> Amqp.depth(rabbit, RabbitConstants.PAYMENT_COMPLETED_QUEUE) == 0,
                "очередь orders.payment-completed не опустела");

        // 5) notification: ПОЛИГЛОТ-очередь (2 binding'а) — оба события записаны
        TestRestTemplate notifRest = new TestRestTemplate();
        String notifUrl = ServiceApps.baseUrl(NOTIFICATION_APP) + "/notifications";
        Wait.untilTrue(Duration.ofSeconds(15), Duration.ofMillis(500),
                () -> notificationKinds(notifRest, notifUrl, orderIdU)
                        .containsAll(List.of("ORDER_CREATED", "ORDER_PAID")),
                "в NotificationLog нет ORDER_CREATED и/или ORDER_PAID: "
                        + "notification должен получить ОБА события "
                        + "(2 binding'а на notifications.order-events)");

        // 6) НАПРЯМУЮ (SQL): audit — копии всех трёх событий (fanout)
        Wait.untilTrue(Duration.ofSeconds(15), Duration.ofMillis(500),
                () -> auditRows(pg, orderId) >= 3,
                "в audit_entries нет копий OrderCreated/PaymentCompleted/OrderPaid "
                        + "(fanout-exchange); найдено строк: %s — audit-listener "
                        + "(задача 03) ещё не пишет или события не публикуются "
                        + "в fanout", auditRows(pg, orderId));
    }

    private static String paymentStatus(TestPostgres pg, UUID orderId) {
        return (String) Sql.one(pg.jdbcUrlFor("paymentdb"), pg.username(), pg.password(),
                "SELECT status FROM payments WHERE order_id = ?", orderId);
    }

    private static int auditRows(TestPostgres pg, String orderId) {
        return Sql.count(pg.jdbcUrlFor("auditdb"), pg.username(), pg.password(),
                "SELECT count(*) FROM audit_entries WHERE payload LIKE ?",
                "%" + orderId + "%");
    }

    @SuppressWarnings("unchecked")
    private static List<String> notificationKinds(TestRestTemplate rest, String url,
                                                  UUID orderId) {
        ResponseEntity<List> response = rest.getForEntity(url, List.class);
        List<String> kinds = new ArrayList<>();
        if (response.getBody() == null) {
            return kinds;
        }
        for (Object item : response.getBody()) {
            Map<String, Object> n = (Map<String, Object>) item;
            if (orderId.equals(UUID.fromString(String.valueOf(n.get("orderId"))))) {
                kinds.add(String.valueOf(n.get("kind")));
            }
        }
        return kinds;
    }

    private static Map<String, Object> orderRequest(String customerId, BigDecimal amount) {
        return Map.of("customerId", customerId, "amount", amount,
                "productId", "product-1", "quantity", 1);
    }
}
