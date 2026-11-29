package com.example.mq.order.api;

import com.example.mq.payment.PaymentApplication;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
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
import org.junit.jupiter.api.condition.EnabledIf;

import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * E2E-тест: order-service разговаривает по РЕАЛЬНОМУ HTTP с РЕАЛЬНЫМ
 * payment-service (он поднимается в этой же JVM на случайном порту,
 * у каждого сервиса — своя PostgreSQL из Testcontainers, свои Flyway-миграции).
 *
 * Схема:
 *   TestRestTemplate -> order-service (REST, случайный порт)
 *                         -> payment-service (REST, случайный порт)
 *   order-service  -> orderdb (PostgreSQL)
 *   payment-service-> paymentdb (PostgreSQL)
 */
@EnabledIf("com.example.mq.order.test.DockerCondition#isDockerAvailable")
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class OrderApiIntegrationTest {

    static final PostgreSQLContainer<?> PG = new PostgreSQLContainer<>("postgres:16-alpine")
            .withDatabaseName("orderdb")
            // init-скрипт выполнится против orderdb и до создаст paymentdb
            .withInitScript("test-postgres-init.sql");

    static ConfigurableApplicationContext paymentApp;
    static String paymentBaseUrl;

    static {
        if (DockerClientFactory.instance().isDockerAvailable()) {
            PG.start();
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
        registry.add("app.payment-service.base-url", () -> paymentBaseUrl);
    }

    @Autowired
    private TestRestTemplate rest;

    @Test
    void createOrder_whenPaymentSucceeds_orderBecomesPaid() {
        ResponseEntity<Map> created = rest.postForEntity(
                "/api/orders",
                body(Map.of("customerId", "customer-1", "amount", new BigDecimal("123.45"))),
                Map.class);

        assertThat(created.getStatusCode().value()).isEqualTo(201);
        assertThat(created.getBody()).containsEntry("status", "PAID");
        assertThat(created.getBody()).containsEntry("customerId", "customer-1");
        String orderId = created.getBody().get("id").toString();

        // Заказ доступен по GET
        ResponseEntity<Map> fetched = rest.getForEntity("/api/orders/" + orderId, Map.class);
        assertThat(fetched.getStatusCode().value()).isEqualTo(200);
        assertThat(fetched.getBody()).containsEntry("status", "PAID");

        // Полный E2E: в БД payment-service действительно появился платёж COMPLETED
        try (Connection c = DriverManager.getConnection(paymentJdbcUrl(), PG.getUsername(), PG.getPassword());
             PreparedStatement ps = c.prepareStatement("SELECT status FROM payments WHERE order_id = ?")) {
            ps.setObject(1, UUID.fromString(orderId));
            try (ResultSet rs = ps.executeQuery()) {
                assertThat(rs.next()).as("payment row for order %s", orderId).isTrue();
                assertThat(rs.getString(1)).isEqualTo("COMPLETED");
            }
        } catch (Exception e) {
            throw new AssertionError("Cannot inspect paymentdb", e);
        }
    }

    @Test
    void createOrder_whenPaymentGatewayFails_orderBecomesFailed() {
        TestRestTemplate paymentRest = new TestRestTemplate();
        try {
            assertThat(paymentRest.exchange(
                    paymentBaseUrl + "/internal/simulator/fail-all", HttpMethod.POST, null, Void.class)
                    .getStatusCode().value()).isEqualTo(204);

            ResponseEntity<Map> created = rest.postForEntity(
                    "/api/orders",
                    body(Map.of("customerId", "customer-2", "amount", new BigDecimal("10.00"))),
                    Map.class);

            assertThat(created.getStatusCode().value()).isEqualTo(201);
            assertThat(created.getBody()).containsEntry("status", "FAILED");
        } finally {
            paymentRest.exchange(paymentBaseUrl + "/internal/simulator/fail-all", HttpMethod.DELETE, null, Void.class);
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
        rest.postForEntity("/api/orders", body(Map.of("customerId", "list-a", "amount", new BigDecimal("1.00"))), Map.class);
        rest.postForEntity("/api/orders", body(Map.of("customerId", "list-b", "amount", new BigDecimal("2.00"))), Map.class);

        ResponseEntity<List> response = rest.getForEntity("/api/orders", List.class);

        assertThat(response.getStatusCode().value()).isEqualTo(200);
        assertThat(response.getBody()).hasSizeGreaterThanOrEqualTo(2);
        assertThat(response.getBody().toString()).contains("list-a").contains("list-b");
    }

    @AfterAll
    static void shutdown() {
        if (paymentApp != null) {
            paymentApp.close();
        }
        if (PG.isRunning()) {
            PG.stop();
        }
    }

    private static HttpEntity<Map> body(Map<String, Object> payload) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        return new HttpEntity<>(payload, headers);
    }
}
