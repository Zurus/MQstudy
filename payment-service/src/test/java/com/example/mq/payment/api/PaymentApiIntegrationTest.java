package com.example.mq.payment.api;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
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
import org.testcontainers.junit.jupiter.Testcontainers;

import java.math.BigDecimal;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Интеграция REST API payment-service + PostgreSQL (Testcontainers) + Flyway
 * + RabbitMQ (Testcontainers: контекст приложения включает AMQP-listener).
 * Без Docker-демона тесты класса пропускаются автоматически.
 */
@Testcontainers(disabledWithoutDocker = true)
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class PaymentApiIntegrationTest {

    static final PostgreSQLContainer<?> PG =
            new PostgreSQLContainer<>("postgres:16-alpine").withDatabaseName("paymentdb");

    static final RabbitMQContainer RABBIT =
            new RabbitMQContainer("rabbitmq:3.13-management-alpine");

    static {
        if (DockerClientFactory.instance().isDockerAvailable()) {
            PG.start();
            RABBIT.start();
        }
    }

    @DynamicPropertySource
    static void datasource(DynamicPropertyRegistry registry) {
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

    @AfterAll
    static void stopContainers() {
        if (RABBIT.isRunning()) {
            RABBIT.stop();
        }
        if (PG.isRunning()) {
            PG.stop();
        }
    }

    @Test
    void postPayment_shouldCreateCompletedPayment() {
        UUID orderId = UUID.randomUUID();

        ResponseEntity<Map> created = rest.postForEntity(
                "/api/payments",
                body(Map.of("orderId", orderId.toString(), "amount", new BigDecimal("250.00"))),
                Map.class);

        assertThat(created.getStatusCode().value()).isEqualTo(201);
        assertThat(created.getBody()).containsEntry("status", "COMPLETED");
        assertThat(created.getBody().get("orderId")).isEqualTo(orderId.toString());

        String paymentId = created.getBody().get("id").toString();

        ResponseEntity<Map> fetched = rest.getForEntity("/api/payments/" + paymentId, Map.class);
        assertThat(fetched.getStatusCode().value()).isEqualTo(200);
        assertThat(fetched.getBody()).containsEntry("orderId", orderId.toString());
        assertThat(fetched.getBody()).containsEntry("status", "COMPLETED");
    }

    @Test
    void postPayment_whenSimulatorFails_shouldReturnFailed() {
        try {
            assertThat(rest.exchange("/internal/simulator/fail-all", HttpMethod.POST, null, Void.class)
                    .getStatusCode().value()).isEqualTo(204);

            ResponseEntity<Map> created = rest.postForEntity(
                    "/api/payments",
                    body(Map.of("orderId", UUID.randomUUID().toString(), "amount", new BigDecimal("10.00"))),
                    Map.class);

            assertThat(created.getStatusCode().value()).isEqualTo(201);
            assertThat(created.getBody()).containsEntry("status", "FAILED");
        } finally {
            rest.exchange("/internal/simulator/fail-all", HttpMethod.DELETE, null, Void.class);
        }
    }

    @Test
    void postPayment_whenInvalidBody_shouldReturn400() {
        ResponseEntity<Map> response = rest.postForEntity(
                "/api/payments",
                body(Map.of("orderId", UUID.randomUUID().toString())), // нет amount
                Map.class);

        assertThat(response.getStatusCode().value()).isEqualTo(400);
        assertThat(response.getBody()).containsKey("detail");
    }

    @Test
    void getPayment_whenUnknown_shouldReturn404() {
        ResponseEntity<Map> response = rest.getForEntity("/api/payments/" + UUID.randomUUID(), Map.class);

        assertThat(response.getStatusCode().value()).isEqualTo(404);
        assertThat(response.getBody()).containsKey("title");
    }

    private static HttpEntity<Map> body(Map<String, Object> payload) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        return new HttpEntity<>(payload, headers);
    }
}
