package com.example.mq.order.api;

import com.example.mq.common.RabbitConstants;
import com.example.mq.payment.PaymentApplication;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.core.Binding;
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
import org.junit.jupiter.api.condition.EnabledIf;

import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * E2E-тест этапа 2: полный событийный путь через РЕАЛЬНЫЙ RabbitMQ (Testcontainers):
 *
 *   TestRestTemplate -> order-service (REST)
 *     -> producer: OrderCreated -> orders.exchange (order.created)
 *     -> очередь payments.order-created
 *     -> payment-service (реальный, поднят в этой же JVM, тот же брокер):
 *          Payment PENDING -> COMPLETED,
 *          producer: PaymentCompleted -> orders.exchange (payment.completed)
 *     -> очередь orders.payment-completed
 *     -> order-service consumer: заказ CREATED -> PAID
 *
 * БД: PostgreSQL из Testcontainers (orderdb + paymentdb, свои Flyway-миграции).
 * «Шпионская» очередь it.spy-events (binding на оба routing key) перехватывает
 * копии сообщений для проверки JSON-контракта и correlationId «в воздухе».
 *
 * Без Docker-демона тесты класса пропускаются автоматически.
 */
@EnabledIf("com.example.mq.order.test.DockerCondition#isDockerAvailable")
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class OrderApiIntegrationTest {

    static final PostgreSQLContainer<?> PG = new PostgreSQLContainer<>("postgres:16-alpine")
            .withDatabaseName("orderdb")
            // init-скрипт создаст и paymentdb в том же контейнере
            .withInitScript("test-postgres-init.sql");

    static final RabbitMQContainer RABBIT = new RabbitMQContainer("rabbitmq:3.13-management-alpine");

    static final String SPY_QUEUE = "it.spy-events";

    static ConfigurableApplicationContext paymentApp;
    static String paymentBaseUrl;

    static {
        if (DockerClientFactory.instance().isDockerAvailable()) {
            PG.start();
            RABBIT.start();
            // run(args) — аргументы командной строки имеют высший приоритет.
            // На classpath тестовой JVM лежат ОБА application.yml (order и payment),
            // поэтому критичные свойства явно переопределяем.
            paymentApp = new SpringApplicationBuilder(PaymentApplication.class)
                    .web(WebApplicationType.SERVLET)
                    .run(
                            "--server.port=0",
                            "--spring.datasource.url=" + paymentJdbcUrl(),
                            "--spring.datasource.username=" + PG.getUsername(),
                            "--spring.datasource.password=" + PG.getPassword(),
                            "--spring.flyway.locations=classpath:db/migration/payment",
                            "--spring.rabbitmq.host=" + RABBIT.getHost(),
                            "--spring.rabbitmq.port=" + RABBIT.getAmqpPort(),
                            "--spring.rabbitmq.username=guest",
                            "--spring.rabbitmq.password=guest",
                            "--logging.level.root=WARN");
            paymentBaseUrl = "http://localhost:" + paymentApp.getEnvironment()
                    .getProperty("local.server.port", Integer.class);
        }
    }

    static String paymentJdbcUrl() {
        return PG.getJdbcUrl().replaceFirst("/orderdb$", "/paymentdb");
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

    private final ObjectMapper json = new ObjectMapper()
            .registerModule(new JavaTimeModule())
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);

    /** Шпионская очередь: копии всех событий обоих routing keys. */
    @BeforeEach
    void declareSpyQueue() {
        rabbitAdmin.declareQueue(QueueBuilder.durable(SPY_QUEUE).build());
        rabbitAdmin.declareBinding(new Binding(
                SPY_QUEUE, Binding.DestinationType.QUEUE,
                RabbitConstants.EXCHANGE, RabbitConstants.ORDER_CREATED_ROUTING_KEY, null));
        rabbitAdmin.declareBinding(new Binding(
                SPY_QUEUE, Binding.DestinationType.QUEUE,
                RabbitConstants.EXCHANGE, RabbitConstants.PAYMENT_COMPLETED_ROUTING_KEY, null));
    }

    @Test
    void createOrder_eventFlow_orderBecomesPaidAndPaymentCompleted() {
        ResponseEntity<Map> created = rest.exchange(
                "/api/orders", HttpMethod.POST,
                entity(Map.of("customerId", "customer-1", "amount", new BigDecimal("123.45")),
                        "e2e-paid-1"),
                Map.class);

        // этап 2: ответ возвращаетСЯ СРАЗУ, статус CREATED (платёж пройдёт асинхронно)
        assertThat(created.getStatusCode().value()).isEqualTo(201);
        assertThat(created.getBody()).containsEntry("status", "CREATED");
        String orderId = created.getBody().get("id").toString();

        // дожидаемся, когда событийный поток доведёт заказ до PAID
        await().atMost(15, TimeUnit.SECONDS).pollInterval(200, TimeUnit.MILLISECONDS)
                .until(() -> "PAID".equals(
                        rest.getForEntity("/api/orders/" + orderId, Map.class).getBody()
                                .get("status")));

        // и в БД payment-service реальный платёж COMPLETED
        assertPaymentStatus(orderId, "COMPLETED");
    }

    @Test
    void eventsOnWire_areJsonAndCarrySameCorrelationId() {
        ResponseEntity<Map> created = rest.exchange(
                "/api/orders", HttpMethod.POST,
                entity(Map.of("customerId", "customer-2", "amount", new BigDecimal("55.10")),
                        "wire-42"),
                Map.class);
        assertThat(created.getStatusCode().value()).isEqualTo(201);
        String orderId = created.getBody().get("id").toString();

        await().atMost(15, TimeUnit.SECONDS).pollInterval(200, TimeUnit.MILLISECONDS)
                .until(() -> "PAID".equals(
                        rest.getForEntity("/api/orders/" + orderId, Map.class).getBody()
                                .get("status")));

        // читаем «из воздуха» (из шпионской очереди) оба события
        List<JsonNode> orderCreatedEvents = new ArrayList<>();
        List<JsonNode> paymentCompletedEvents = new ArrayList<>();
        drainSpyQueue(orderCreatedEvents, paymentCompletedEvents);

        JsonNode orderCreated = orderCreatedEvents.stream()
                .filter(n -> n.path("orderId").asText().equals(orderId)).findFirst()
                .orElseThrow(() -> new AssertionError("OrderCreated for " + orderId
                        + " not found in spy queue, got: " + orderCreatedEvents));
        JsonNode paymentCompleted = paymentCompletedEvents.stream()
                .filter(n -> n.path("orderId").asText().equals(orderId)).findFirst()
                .orElseThrow(() -> new AssertionError("PaymentCompleted for " + orderId
                        + " not found in spy queue, got: " + paymentCompletedEvents));

        // OrderCreated: полный JSON-контракт
        assertThat(orderCreated.fieldNames()).toIterable().containsExactlyInAnyOrder(
                "eventId", "orderId", "customerId", "amount", "occurredAt", "correlationId");
        assertThat(orderCreated.path("customerId").asText()).isEqualTo("customer-2");
        assertThat(orderCreated.path("amount").decimalValue()).isEqualByComparingTo("55.10");
        Instant.parse(orderCreated.path("occurredAt").asText()); // ISO-8601
        assertThat(orderCreated.path("correlationId").asText()).isEqualTo("wire-42");

        // PaymentCompleted: тот же correlationId прошёл весь путь
        assertThat(paymentCompleted.fieldNames()).toIterable().containsExactlyInAnyOrder(
                "eventId", "paymentId", "orderId", "amount", "occurredAt", "correlationId");
        assertThat(paymentCompleted.path("correlationId").asText()).isEqualTo("wire-42");
        assertThat(paymentCompleted.path("paymentId").asText()).isNotBlank();
        Instant.parse(paymentCompleted.path("occurredAt").asText());
    }

    @Test
    void createOrder_whenGatewayTransientlyDown_shouldRetryAndSucceedWithoutDuplicates() throws Exception {
        TestRestTemplate paymentRest = new TestRestTemplate();
        try {
            // шлюз временно недоступен (TransientException -> retry-очередь с backoff)
            assertThat(paymentRest.exchange(
                    paymentBaseUrl + "/internal/simulator/fail-all", HttpMethod.POST, null, Void.class)
                    .getStatusCode().value()).isEqualTo(204);

            ResponseEntity<Map> created = rest.postForEntity(
                    "/api/orders",
                    body(Map.of("customerId", "customer-3", "amount", new BigDecimal("10.00"))),
                    Map.class);
            assertThat(created.getStatusCode().value()).isEqualTo(201);
            String orderId = created.getBody().get("id").toString();

            // даём первой попытке упасть (TTL первой retry-задержки = 1s),
            // затем «чиним» шлюз
            Thread.sleep(1500);
            paymentRest.exchange(paymentBaseUrl + "/internal/simulator/fail-all",
                    HttpMethod.DELETE, null, Void.class);

            // на одной из следующих доставок (2s, 4s) шлюз уже доступен:
            // платёж COMPLETED, заказ PAID
            await().atMost(30, TimeUnit.SECONDS).pollInterval(300, TimeUnit.MILLISECONDS)
                    .until(() -> "PAID".equals(
                            rest.getForEntity("/api/orders/" + orderId, Map.class).getBody()
                                    .get("status")));

            assertPaymentStatus(orderId, "COMPLETED");
            // retry был идемпотентным: ровно одна запись платежа на заказ
            assertThat(paymentRowCount(orderId)).isEqualTo(1);
        } finally {
            paymentRest.exchange(paymentBaseUrl + "/internal/simulator/fail-all",
                    HttpMethod.DELETE, null, Void.class);
        }
    }

    @Test
    void createOrder_whenInvalidBody_shouldReturn400() {
        ResponseEntity<Map> response = rest.postForEntity(
                "/api/orders",
                body(Map.of("amount", new BigDecimal("10.00"))), // нет customerId
                Map.class);

        assertThat(response.getStatusCode().value()).isEqualTo(400);
        assertThat(response.getBody()).containsKey("detail");
    }

    @Test
    void getOrder_whenUnknown_shouldReturn404() {
        ResponseEntity<Map> response = rest.getForEntity("/api/orders/" + UUID.randomUUID(), Map.class);

        assertThat(response.getStatusCode().value()).isEqualTo(404);
        assertThat(response.getBody()).containsKey("title");
    }

    @Test
    void listOrders_shouldContainCreatedOrders() {
        rest.postForEntity("/api/orders",
                body(Map.of("customerId", "list-a", "amount", new BigDecimal("1.00"))), Map.class);
        rest.postForEntity("/api/orders",
                body(Map.of("customerId", "list-b", "amount", new BigDecimal("2.00"))), Map.class);

        ResponseEntity<List> response = rest.getForEntity("/api/orders", List.class);

        assertThat(response.getStatusCode().value()).isEqualTo(200);
        assertThat(response.getBody()).hasSizeGreaterThanOrEqualTo(2);
        assertThat(response.getBody().toString()).contains("list-a").contains("list-b");
    }

    /** Считывает шпионскую очередь до пустоты, сортируя события по routing-контракту. */
    private void drainSpyQueue(List<JsonNode> orderCreated, List<JsonNode> paymentCompleted) {
        var message = rabbit.receive(SPY_QUEUE, 500);
        while (message != null) {
            try {
                JsonNode node = json.readTree(new String(message.getBody()));
                if (node.has("paymentId")) {
                    paymentCompleted.add(node);
                } else {
                    orderCreated.add(node);
                }
            } catch (Exception e) {
                throw new AssertionError("Bad JSON in spy queue: " + new String(message.getBody()), e);
            }
            message = rabbit.receive(SPY_QUEUE, 500);
        }
    }

    private String paymentStatus(String orderId) {
        try (Connection c = DriverManager.getConnection(paymentJdbcUrl(), PG.getUsername(), PG.getPassword());
             PreparedStatement ps = c.prepareStatement("SELECT status FROM payments WHERE order_id = ?")) {
            ps.setObject(1, UUID.fromString(orderId));
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getString(1) : null;
            }
        } catch (Exception e) {
            throw new AssertionError("Cannot inspect paymentdb", e);
        }
    }

    private int paymentRowCount(String orderId) {
        try (Connection c = DriverManager.getConnection(paymentJdbcUrl(), PG.getUsername(), PG.getPassword());
             PreparedStatement ps = c.prepareStatement("SELECT count(*) FROM payments WHERE order_id = ?")) {
            ps.setObject(1, UUID.fromString(orderId));
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getInt(1);
            }
        } catch (Exception e) {
            throw new AssertionError("Cannot inspect paymentdb", e);
        }
    }

    private void assertPaymentStatus(String orderId, String expected) {
        assertThat(paymentStatus(orderId)).as("payment status for order " + orderId).isEqualTo(expected);
    }

    @AfterAll
    static void shutdown() {
        if (paymentApp != null) {
            paymentApp.close();
        }
        if (RABBIT.isRunning()) {
            RABBIT.stop();
        }
        if (PG.isRunning()) {
            PG.stop();
        }
    }

    private static HttpEntity<Map> body(Map<String, Object> payload) {
        return entity(payload, null);
    }

    /** Тело + опциональный заголовок X-Correlation-Id. */
    private static HttpEntity<Map> entity(Map<String, Object> payload, String correlationId) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        if (correlationId != null) {
            headers.set("X-Correlation-Id", correlationId);
        }
        return new HttpEntity<>(payload, headers);
    }
}
