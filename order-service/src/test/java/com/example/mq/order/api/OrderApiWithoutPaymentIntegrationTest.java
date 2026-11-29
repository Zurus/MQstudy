package com.example.mq.order.api;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.PostgreSQLContainer;
import org.junit.jupiter.api.condition.EnabledIf;

import java.io.IOException;
import java.net.ServerSocket;
import java.math.BigDecimal;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Сценарий «payment-service недоступен»: base-url указывает на закрытый порт.
 * Ожидаемое поведение этапа 1: заказ создаётся, платёж не пройдёт,
 * статус заказа становится FAILED (см. ограничения HTTP-интеграции в README).
 */
@EnabledIf("com.example.mq.order.test.DockerCondition#isDockerAvailable")
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class OrderApiWithoutPaymentIntegrationTest {

    static final PostgreSQLContainer<?> PG =
            new PostgreSQLContainer<>("postgres:16-alpine").withDatabaseName("orderdb");

    /** Свободный порт, на котором никто не слушает -> connection refused. */
    static final int DEAD_PORT;

    static {
        if (DockerClientFactory.instance().isDockerAvailable()) {
            PG.start();
        }
        try (ServerSocket socket = new ServerSocket(0)) {
            DEAD_PORT = socket.getLocalPort();
        } catch (IOException e) {
            throw new IllegalStateException("Cannot reserve dead port", e);
        }
    }

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", PG::getJdbcUrl);
        registry.add("spring.datasource.username", PG::getUsername);
        registry.add("spring.datasource.password", PG::getPassword);
        registry.add("app.payment-service.base-url", () -> "http://localhost:" + DEAD_PORT);
    }

    @Autowired
    private TestRestTemplate rest;

    @Test
    void createOrder_whenPaymentServiceDown_orderBecomesFailed() {
        ResponseEntity<Map> created = rest.postForEntity(
                "/api/orders",
                body(Map.of("customerId", "customer-3", "amount", new BigDecimal("99.99"))),
                Map.class);

        assertThat(created.getStatusCode().value()).isEqualTo(201);
        assertThat(created.getBody()).containsEntry("status", "FAILED");
    }

    @AfterAll
    static void shutdown() {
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
