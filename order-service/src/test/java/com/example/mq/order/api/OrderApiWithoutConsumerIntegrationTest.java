package com.example.mq.order.api;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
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
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Сценарий этапа 2 «потребителя нет»: payment-service не запущен,
 * очередь payments.order-created никто не слушает.
 *
 * Контраст с этапом 1: заказ НЕ помечается FAILED — он остаётся CREATED,
 * а событие OrderCreated ждёт в очереди (если consumer появится — дообработает).
 * Как сделать этот сценарий надёжным (TTL, retry, алерты) — этапы 3-4.
 */
@EnabledIf("com.example.mq.order.test.DockerCondition#isDockerAvailable")
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class OrderApiWithoutConsumerIntegrationTest {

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

    @Autowired
    private RabbitTemplate rabbit;

    @Test
    void createOrder_whenNoConsumer_orderStaysCreatedAndEventWaitsInQueue() {
        ResponseEntity<Map> created = rest.postForEntity(
                "/api/orders",
                body(Map.of("customerId", "customer-3", "amount", new BigDecimal("99.99"))),
                Map.class);

        assertThat(created.getStatusCode().value()).isEqualTo(201);
        assertThat(created.getBody()).containsEntry("status", "CREATED");
        String orderId = created.getBody().get("id").toString();

        // событие лежит в очереди payments.order-created (queueDeclarePassive
        // возвращает число сообщений и не трогает саму очередь)
        await().atMost(5, TimeUnit.SECONDS)
                .until(() -> rabbit.execute(
                        channel -> channel.queueDeclarePassive("payments.order-created"))
                        .getMessageCount() >= 1);

        // и заказ по-прежнему CREATED (никто платёж не проводит)
        await().atMost(1, TimeUnit.SECONDS).until(() -> true);
        assertThat(rest.getForEntity("/api/orders/" + orderId, Map.class).getBody()
                .get("status")).isEqualTo("CREATED");
    }

    @AfterAll
    static void shutdown() {
        if (RABBIT.isRunning()) {
            RABBIT.stop();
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
