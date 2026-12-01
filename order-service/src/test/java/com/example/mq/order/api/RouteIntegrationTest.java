package com.example.mq.order.api;

import com.example.mq.audit.AuditApplication;
import com.example.mq.common.RabbitConstants;
import com.example.mq.inventory.InventoryApplication;
import com.example.mq.notification.NotificationApplication;
import com.example.mq.payment.PaymentApplication;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIf;
import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.QueueBuilder;
import org.springframework.amqp.rabbit.core.RabbitAdmin;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.containers.RabbitMQContainer;

import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * E2E-тест этапа 4 (маршрутизация): ПЯТЬ сервисов в одной JVM + реальные
 * PostgreSQL (4 БД) и RabbitMQ (Testcontainers):
 *
 * <pre>
 * order-service (REST, :random)
 *   ├── OrderCreated -> orders.direct  [order.created]  -> payment-service
 *   ├── OrderCreated -> orders.exchange [order.created] -> inventory-service
 *   │                                   [order.created] -> notification-service
 *   ├── OrderPaid    -> orders.exchange [order.paid]    -> notification-service
 *   ├── OrderCancelled -> orders.exchange [order.cancelled] (только audit-копия)
 *   ├── PaymentCompleted (payment-svc) -> orders.exchange [payment.completed] -> order-service
 *   └── ВСЕ события -> orders.fanout (routing key не значится) -> audit-service
 * </pre>
 *
 * Проверяем: direct-путь платежа, topic-фильтрацию (order.paid НЕ попадает
 * в payment), fanout-копии в audit, «неверный» routing key, устойчивость
 * доставки к сбою одного consumer'а (inventory fail-all), отмену заказа.
 *
 * Без Docker-демона тесты класса пропускаются автоматически.
 */
@EnabledIf("com.example.mq.order.test.DockerCondition#isDockerAvailable")
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class RouteIntegrationTest {

    static final PostgreSQLContainer<?> PG = new PostgreSQLContainer<>("postgres:16-alpine")
            .withDatabaseName("orderdb")
            // init-скрипт создаст paymentdb, inventorydb, auditdb
            .withInitScript("test-postgres-init.sql");

    static final RabbitMQContainer RABBIT = new RabbitMQContainer("rabbitmq:3.13-management-alpine");

    /** Шпион: ЛЮБОЕ сообщение topic-exchange (binding key «#»). */
    static final String SPY_TOPIC_ALL = "it.spy.topic-all";
    /** Шпион: сообщения direct-exchange с ключом order.created (платёжный путь). */
    static final String SPY_DIRECT_CREATED = "it.spy.direct-created";
    /** Шпион: сообщения direct-exchange с ключом order.paid (ожидаем пусто). */
    static final String SPY_DIRECT_PAID = "it.spy.direct-paid";

    static ConfigurableApplicationContext paymentApp;
    static ConfigurableApplicationContext inventoryApp;
    static ConfigurableApplicationContext notificationApp;
    static ConfigurableApplicationContext auditApp;
    static String paymentBaseUrl;
    static String inventoryBaseUrl;
    static String notificationBaseUrl;

    static {
        if (DockerClientFactory.instance().isDockerAvailable()) {
            PG.start();
            RABBIT.start();

            // Аргументы командной строки имеют высший приоритет: на classpath
            // тестовой JVM лежат ВСЕ application.yml, критичные свойства
            // переопределяем явно (как в OrderApiIntegrationTest).
            paymentApp = new SpringApplicationBuilder(PaymentApplication.class)
                    .web(WebApplicationType.SERVLET)
                    .run(argsWithRabbit(
                            "--server.port=0",
                            "--spring.datasource.url=" + jdbcUrl("paymentdb"),
                            "--spring.datasource.username=" + PG.getUsername(),
                            "--spring.datasource.password=" + PG.getPassword(),
                            "--spring.flyway.locations=classpath:db/migration/payment",
                            "--logging.level.root=WARN"));

            inventoryApp = new SpringApplicationBuilder(InventoryApplication.class)
                    .web(WebApplicationType.SERVLET)
                    .run(argsWithRabbit(
                            "--server.port=0",
                            "--spring.datasource.url=" + jdbcUrl("inventorydb"),
                            "--spring.datasource.username=" + PG.getUsername(),
                            "--spring.datasource.password=" + PG.getPassword(),
                            "--spring.flyway.locations=classpath:db/migration/inventory",
                            "--logging.level.root=WARN"));

            // notification-service без БД (уведомления в памяти) — DataSource
            // отключаем явно, какой бы application.yml ни «выиграл»
            notificationApp = new SpringApplicationBuilder(NotificationApplication.class)
                    .web(WebApplicationType.SERVLET)
                    .run(argsWithRabbit(
                            "--server.port=0",
                            "--spring.autoconfigure.exclude="
                                    + "org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration,"
                                    + "org.springframework.boot.autoconfigure.orm.jpa.HibernateJpaAutoConfiguration",
                            "--logging.level.root=WARN"));

            auditApp = new SpringApplicationBuilder(AuditApplication.class)
                    .web(WebApplicationType.SERVLET)
                    .run(argsWithRabbit(
                            "--server.port=0",
                            "--spring.datasource.url=" + jdbcUrl("auditdb"),
                            "--spring.datasource.username=" + PG.getUsername(),
                            "--spring.datasource.password=" + PG.getPassword(),
                            "--spring.flyway.locations=classpath:db/migration/audit",
                            "--logging.level.root=WARN"));

            paymentBaseUrl = base(paymentApp);
            inventoryBaseUrl = base(inventoryApp);
            notificationBaseUrl = base(notificationApp);
        }
    }

    private static String[] argsWithRabbit(String... extra) {
        List<String> all = new ArrayList<>(List.of(rabbitArgs()));
        all.addAll(List.of(extra));
        return all.toArray(new String[0]);
    }

    private static String[] rabbitArgs() {
        return new String[]{
                "--spring.rabbitmq.host=" + RABBIT.getHost(),
                "--spring.rabbitmq.port=" + RABBIT.getAmqpPort(),
                "--spring.rabbitmq.username=guest",
                "--spring.rabbitmq.password=guest"};
    }

    private static String base(ConfigurableApplicationContext app) {
        return "http://localhost:"
                + app.getEnvironment().getProperty("local.server.port", Integer.class);
    }

    private static String jdbcUrl(String db) {
        return PG.getJdbcUrl().replaceFirst("/orderdb$", "/" + db);
    }

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", PG::getJdbcUrl);
        registry.add("spring.datasource.username", PG::getUsername);
        registry.add("spring.datasource.password", PG::getPassword);
        registry.add("spring.rabbitmq.host", RABBIT::getHost);
        registry.add("spring.rabbitmq.port", RABBIT::getAmqpPort);
        registry.add("spring.rabbitmq.username", () -> "guest");
        registry.add("spring.rabbitmq.password", () -> "guest");
    }

    @Autowired
    private TestRestTemplate rest;

    @Autowired
    private RabbitAdmin rabbitAdmin;

    @Autowired
    private RabbitTemplate rabbit;

    @BeforeEach
    void declareSpyQueues() {
        rabbitAdmin.declareQueue(QueueBuilder.durable(SPY_TOPIC_ALL).build());
        rabbitAdmin.declareBinding(binding(SPY_TOPIC_ALL, RabbitConstants.EXCHANGE, "#"));
        rabbitAdmin.declareQueue(QueueBuilder.durable(SPY_DIRECT_CREATED).build());
        rabbitAdmin.declareBinding(binding(SPY_DIRECT_CREATED, RabbitConstants.EXCHANGE_DIRECT,
                RabbitConstants.ORDER_CREATED_ROUTING_KEY));
        rabbitAdmin.declareQueue(QueueBuilder.durable(SPY_DIRECT_PAID).build());
        rabbitAdmin.declareBinding(binding(SPY_DIRECT_PAID, RabbitConstants.EXCHANGE_DIRECT,
                RabbitConstants.ORDER_PAID_ROUTING_KEY));
    }

    private Binding binding(String queue, String exchangeName, String routingKey) {
        return new Binding(queue, Binding.DestinationType.QUEUE, exchangeName, routingKey, null);
    }

    // ============================ ТЕСТЫ ============================

    /**
     * 1) OrderCreated доставляется payment (direct), inventory и notification
     *    (topic) — три ветки одного события.
     */
    @Test
    void orderCreated_reachesPaymentInventoryAndNotification() {
        String orderId = createOrder("route-created-" + UUID.randomUUID(), "100.00");

        // ветка 1: payment-service обработал (через DIRECT exchange)
        await().atMost(15, TimeUnit.SECONDS).pollInterval(200, TimeUnit.MILLISECONDS)
                .until(() -> "PAID".equals(orderStatus(orderId)));
        assertThat(paymentStatus(orderId)).isEqualTo("COMPLETED");
        // подтверждение direct-пути: OrderCreated реально шёл через direct-exchange
        assertThat(spyTypes(SPY_DIRECT_CREATED)).contains(orderCreatedType());

        // ветка 2: inventory-service зарезервировал (через TOPIC exchange)
        await().atMost(10, TimeUnit.SECONDS).pollInterval(200, TimeUnit.MILLISECONDS)
                .until(() -> "RESERVED".equals(reservationStatus(orderId)));

        // ветка 3: notification-service получил ORDER_CREATED (TOPIC, binding order.created)
        await().atMost(10, TimeUnit.SECONDS).pollInterval(200, TimeUnit.MILLISECONDS)
                .until(() -> notificationKinds(orderId).contains("ORDER_CREATED"));
    }

    /**
     * 2) OrderPaid доставляется notification (topic, binding order.paid),
     *    но НЕ payment: в direct-exchange нет binding'а order.paid,
     *    а payments.order-created связан только с order.created.
     */
    @Test
    void orderPaid_reachesNotification_butNotPayment() {
        String orderId = createOrder("route-paid-" + UUID.randomUUID(), "200.00");

        await().atMost(15, TimeUnit.SECONDS).pollInterval(200, TimeUnit.MILLISECONDS)
                .until(() -> "PAID".equals(orderStatus(orderId)));

        // notification получил И created, И paid
        await().atMost(10, TimeUnit.SECONDS).pollInterval(200, TimeUnit.MILLISECONDS)
                .until(() -> {
                    List<String> kinds = notificationKinds(orderId);
                    return kinds.contains("ORDER_CREATED") && kinds.contains("ORDER_PAID");
                });

        // «воздух»: OrderPaid был на topic-exchange (шпион «#» его видел)
        assertThat(spyTypes(SPY_TOPIC_ALL)).contains(orderPaidType());

        // …но в payment-service НЕ попал: ровно один платёж, дублей нет
        assertThat(paymentRowCount(orderId)).isEqualTo(1);

        // и на direct-exchange order.paid никто не ждёт:
        // шпион с binding order.paid на direct-обмен пуст
        assertThat(spyTypes(SPY_DIRECT_PAID)).doesNotContain(orderPaidType());
    }

    /**
     * 3) Fanout: audit-service получает КОПИЮ КАЖДОГО события сценария —
     *    у fanout routing key не значится, связанные очереди получают всё.
     */
    @Test
    void audit_receivesEveryEventThroughFanout() {
        String correlationId = "route-fanout-" + UUID.randomUUID();
        createOrder(correlationId, "300.00");

        await().atMost(20, TimeUnit.SECONDS).pollInterval(300, TimeUnit.MILLISECONDS)
                .until(() -> auditTypes(correlationId).containsAll(List.of(
                        "com.example.mq.common.OrderCreatedEvent",
                        "com.example.mq.common.InventoryReservedEvent",
                        "com.example.mq.common.PaymentCompletedEvent",
                        "com.example.mq.common.OrderPaidEvent")));
    }

    /**
     * 4) Неверный routing key: сообщение ДОШЛО до topic-exchange, но не
     *    попало ни в одну consumer-очередь (binding keys не совпали)
     *    и не попало в fanout (туда его не публиковали).
     */
    @Test
    void wrongRoutingKey_doesNotLeakIntoConsumerQueues() throws Exception {
        // шпион, связанный ВСЕМИ binding keys consumers
        String spyConsumerKeys = "it.spy.consumer-keys-" + UUID.randomUUID();
        rabbitAdmin.declareQueue(QueueBuilder.durable(spyConsumerKeys).build());
        rabbitAdmin.declareBinding(binding(spyConsumerKeys, RabbitConstants.EXCHANGE,
                RabbitConstants.ORDER_CREATED_ROUTING_KEY));
        rabbitAdmin.declareBinding(binding(spyConsumerKeys, RabbitConstants.EXCHANGE,
                RabbitConstants.ORDER_PAID_ROUTING_KEY));
        rabbitAdmin.declareBinding(binding(spyConsumerKeys, RabbitConstants.EXCHANGE,
                RabbitConstants.PAYMENT_COMPLETED_ROUTING_KEY));
        drain(SPY_TOPIC_ALL);

        String bogus = "bogus-" + UUID.randomUUID();
        rabbit.convertAndSend(RabbitConstants.EXCHANGE, "totally.wrong.key",
                Map.of("marker", bogus));

        // дошло до exchange: шпион «#» сообщение видит (по маркеру в теле)
        await().atMost(5, TimeUnit.SECONDS).pollInterval(100, TimeUnit.MILLISECONDS)
                .until(() -> spyBodies(SPY_TOPIC_ALL).stream().anyMatch(b -> b.contains(bogus)));

        // …но ни под одним consumer-binding не прошло
        Thread.sleep(500); // даём брокеру время (если бы маршрут был — он бы успел)
        assertThat(spyBodies(spyConsumerKeys)).noneMatch(b -> b.contains(bogus));

        // и fanout туда не ведёт (публиковали только в topic): audit не пострадал
        assertThat(auditPayloadCount(bogus)).isZero();
    }

    /**
     * 5) Сбой одного consumer'а (inventory: всё «нет на складе») НЕ мешает
     *    другим: платёж COMPLETED, заказ PAID, notification получил события,
     *    audit записал InventoryFailed.
     */
    @Test
    void inventoryFailure_doesNotBlockOtherConsumers() {
        TestRestTemplate inventoryRest = new TestRestTemplate();
        try {
            assertThat(inventoryRest.exchange(
                    inventoryBaseUrl + "/internal/simulator/out-of-stock",
                    HttpMethod.POST, null, Void.class).getStatusCode().value()).isEqualTo(204);

            String correlationId = "route-isolated-" + UUID.randomUUID();
            String orderId = createOrder(correlationId, "400.00");

            // платёж и уведомления работают НЕСМОТРЯ на сбой инвентаря
            await().atMost(20, TimeUnit.SECONDS).pollInterval(300, TimeUnit.MILLISECONDS)
                    .until(() -> "PAID".equals(orderStatus(orderId)));
            assertThat(paymentStatus(orderId)).isEqualTo("COMPLETED");
            await().atMost(10, TimeUnit.SECONDS).pollInterval(200, TimeUnit.MILLISECONDS)
                    .until(() -> {
                        List<String> kinds = notificationKinds(orderId);
                        return kinds.contains("ORDER_CREATED") && kinds.contains("ORDER_PAID");
                    });

            // инвентарь честно записал FAILED и опубликовал InventoryFailed
            await().atMost(10, TimeUnit.SECONDS).pollInterval(200, TimeUnit.MILLISECONDS)
                    .until(() -> "FAILED".equals(reservationStatus(orderId)));
            assertThat(auditTypes(correlationId))
                    .contains("com.example.mq.common.InventoryFailedEvent");
        } finally {
            inventoryRest.exchange(inventoryBaseUrl + "/internal/simulator/out-of-stock",
                    HttpMethod.DELETE, null, Void.class);
        }
    }

    /**
     * 6) OrderCancelled: отмена CREATED-заказа публикует событие; в audit
     *    оно пришло через fanout (функциональных потребителей нет).
     */
    @Test
    void cancelledOrder_eventReachesAuditThroughFanout() {
        TestRestTemplate paymentRest = new TestRestTemplate();
        try {
            // фиксируем платёж в retry (transient), чтобы заказ гарантированно
            // оставался CREATED на время отмены
            paymentRest.exchange(paymentBaseUrl + "/internal/simulator/fail-all",
                    HttpMethod.POST, null, Void.class);

            String correlationId = "route-cancel-" + UUID.randomUUID();
            String orderId = createOrder(correlationId, "500.00");

            ResponseEntity<Map> cancelled = rest.postForEntity(
                    "/api/orders/" + orderId + "/cancel", null, Map.class);
            assertThat(cancelled.getStatusCode().value()).isEqualTo(200);
            assertThat(cancelled.getBody()).containsEntry("status", "CANCELLED");

            await().atMost(10, TimeUnit.SECONDS).pollInterval(200, TimeUnit.MILLISECONDS)
                    .until(() -> auditTypes(correlationId)
                            .contains("com.example.mq.common.OrderCancelledEvent"));
        } finally {
            paymentRest.exchange(paymentBaseUrl + "/internal/simulator/fail-all",
                    HttpMethod.DELETE, null, Void.class);
        }
    }

    // ============================ ХЕЛПЕРЫ ============================

    private String createOrder(String correlationId, String amount) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        headers.set("X-Correlation-Id", correlationId);
        ResponseEntity<Map> created = rest.exchange(
                "/api/orders", HttpMethod.POST,
                new HttpEntity<>(Map.of("customerId", "route-cust",
                        "amount", new BigDecimal(amount)),
                        headers),
                Map.class);
        assertThat(created.getStatusCode().value()).isEqualTo(201);
        return created.getBody().get("id").toString();
    }

    private String orderStatus(String orderId) {
        Map body = rest.getForEntity("/api/orders/" + orderId, Map.class).getBody();
        return body == null ? null : String.valueOf(body.get("status"));
    }

    @SuppressWarnings("unchecked")
    private List<String> notificationKinds(String orderId) {
        ResponseEntity<?> response =
                rest.getForEntity(notificationBaseUrl + "/notifications", List.class);
        List<String> kinds = new ArrayList<>();
        if (!(response.getBody() instanceof List<?> list)) {
            return kinds;
        }
        for (Object item : list) {
            if (item instanceof Map<?, ?> n && orderId.equals(String.valueOf(n.get("orderId")))) {
                kinds.add(String.valueOf(n.get("kind")));
            }
        }
        return kinds;
    }

    /** Типы событий (заголовок __TypeId__) в шпионской очереди (очередь дренируется). */
    private List<String> spyTypes(String queue) {
        List<String> types = new ArrayList<>();
        for (Message m : drainQueue(queue)) {
            Object typeId = m.getMessageProperties().getHeaders()
                    .get(RabbitConstants.TYPE_ID_HEADER);
            types.add(typeId == null ? "unknown" : typeId.toString());
        }
        return types;
    }

    private List<String> spyBodies(String queue) {
        List<String> bodies = new ArrayList<>();
        for (Message m : drainQueue(queue)) {
            bodies.add(new String(m.getBody()));
        }
        return bodies;
    }

    private List<Message> drainQueue(String queue) {
        List<Message> messages = new ArrayList<>();
        Message m = rabbit.receive(queue, 300);
        while (m != null) {
            messages.add(m);
            m = rabbit.receive(queue, 300);
        }
        return messages;
    }

    private void drain(String queue) {
        drainQueue(queue);
    }

    private String orderCreatedType() {
        return com.example.mq.common.OrderCreatedEvent.class.getName();
    }

    private String orderPaidType() {
        return com.example.mq.common.OrderPaidEvent.class.getName();
    }

    // ---------- JDBC-просмотр «чужих» БД ----------

    private String paymentStatus(String orderId) {
        return (String) jdbcOneIn("paymentdb", "SELECT status FROM payments WHERE order_id = ?",
                orderId);
    }

    private int paymentRowCount(String orderId) {
        return ((Number) jdbcOneIn("paymentdb",
                "SELECT count(*) FROM payments WHERE order_id = ?", orderId)).intValue();
    }

    private String reservationStatus(String orderId) {
        return (String) jdbcOneIn("inventorydb",
                "SELECT status FROM reservations WHERE id = ?", orderId);
    }

    private List<String> auditTypes(String correlationId) {
        try (Connection c = DriverManager.getConnection(jdbcUrl("auditdb"),
                PG.getUsername(), PG.getPassword());
             PreparedStatement ps = c.prepareStatement(
                     "SELECT type FROM audit_entries WHERE correlation_id = ?")) {
            ps.setString(1, correlationId);
            try (ResultSet rs = ps.executeQuery()) {
                List<String> types = new ArrayList<>();
                while (rs.next()) {
                    types.add(rs.getString(1));
                }
                return types;
            }
        } catch (Exception e) {
            throw new AssertionError("Cannot inspect auditdb", e);
        }
    }

    private int auditPayloadCount(String marker) {
        try (Connection c = DriverManager.getConnection(jdbcUrl("auditdb"),
                PG.getUsername(), PG.getPassword());
             PreparedStatement ps = c.prepareStatement(
                     "SELECT count(*) FROM audit_entries WHERE payload LIKE ?")) {
            ps.setString(1, "%" + marker + "%");
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getInt(1);
            }
        } catch (Exception e) {
            throw new AssertionError("Cannot inspect auditdb", e);
        }
    }

    private Object jdbcOneIn(String db, String sql, String uuidArg) {
        try (Connection c = DriverManager.getConnection(jdbcUrl(db),
                PG.getUsername(), PG.getPassword());
             PreparedStatement ps = c.prepareStatement(sql)) {
            ps.setObject(1, UUID.fromString(uuidArg));
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getObject(1) : null;
            }
        } catch (Exception e) {
            throw new AssertionError("Cannot query " + db, e);
        }
    }

    @AfterAll
    static void shutdown() {
        for (ConfigurableApplicationContext app :
                List.of(paymentApp, inventoryApp, notificationApp, auditApp)) {
            if (app != null) {
                app.close();
            }
        }
        if (RABBIT.isRunning()) {
            RABBIT.stop();
        }
        if (PG.isRunning()) {
            PG.stop();
        }
    }
}
