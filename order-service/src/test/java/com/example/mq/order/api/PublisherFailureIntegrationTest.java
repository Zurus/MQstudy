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
import org.testcontainers.containers.RabbitMQContainer;
import org.junit.jupiter.api.condition.EnabledIf;

import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Интеграция этапа 3: publisher confirms при ПАДЕНИИ брокера.
 *
 * Поднят ТОЛЬКО order-service (consumer не нужен — проверяется сторона издателя):
 *  1. брокер жив  -> POST /api/orders = 201 (публикация подтверждена);
 *  2. брокер пал  -> POST /api/orders = 500 (EventPublishException: подтверждения
 *     нет) и заказ закоммичен в БД со статусом CREATED.
 *
 * Ключевое свойство: событие НЕ теряется «молча» — клиент получает явную 5xx,
 * а заказ виден в БД (чтобы его можно было найти и дослать; полное решение —
 * outbox, этап 4).
 *
 * Без Docker-демона тесты класса пропускаются автоматически.
 */
@EnabledIf("com.example.mq.order.test.DockerCondition#isDockerAvailable")
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class PublisherFailureIntegrationTest {

    static final PostgreSQLContainer<?> PG =
            new PostgreSQLContainer<>("postgres:16-alpine").withDatabaseName("orderdb");

    static final RabbitMQContainer RABBIT = new RabbitMQContainer("rabbitmq:3.13-management-alpine");

    static {
        if (DockerClientFactory.instance().isDockerAvailable()) {
            PG.start();
            RABBIT.start();
        }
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

    @Test
    void publishWithoutBroker_returns500_andOrderStaysCreatedInDb() throws Exception {
        String customerId = "pubfail-" + UUID.randomUUID();

        // 1) sanity: брокер жив, публикация подтверждена -> 201 CREATED
        ResponseEntity<Map> ok = rest.postForEntity("/api/orders",
                body(Map.of("customerId", customerId + "-up", "amount", new BigDecimal("1.00"))),
                Map.class);
        assertThat(ok.getStatusCode().value()).isEqualTo(201);
        assertThat(ok.getBody()).containsEntry("status", "CREATED");

        // 2) «убиваем» брокер
        RABBIT.stop();
        // даём время, чтобы TCP-соединения реально легли
        Thread.sleep(1000);

        // 3) следующая публикация: подтверждения нет -> EventPublishException -> 500
        //    (связывание нового соединения падает сразу либо по confirm-timeout —
        //    оба пути приводят к 500, а не к 201 «мы опубликовали»)
        ResponseEntity<Map> failed = rest.postForEntity("/api/orders",
                body(Map.of("customerId", customerId, "amount", new BigDecimal("2.00"))),
                Map.class);

        assertThat(failed.getStatusCode().value()).isEqualTo(500);
        assertThat(failed.getBody().toString())
                .containsIgnoringCase("not confirmed by the broker");

        // 4) заказ закоммичен в БД со статусом CREATED — не «молчаливая потеря»:
        //    его можно найти и дослать (outbox — этап 4)
        try (Connection c = DriverManager.getConnection(PG.getJdbcUrl(), PG.getUsername(), PG.getPassword());
             PreparedStatement ps = c.prepareStatement(
                     "SELECT status FROM orders WHERE customer_id = ?")) {
            ps.setString(1, customerId);
            try (ResultSet rs = ps.executeQuery()) {
                assertThat(rs.next()).as("order row for " + customerId).isTrue();
                assertThat(rs.getString(1)).isEqualTo("CREATED");
            }
        }
    }

    private static HttpEntity<Map> body(Map<String, Object> payload) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        return new HttpEntity<>(payload, headers);
    }

    @AfterAll
    static void shutdown() {
        if (PG.isRunning()) {
            PG.stop();
        }
    }
}
