package com.example.mq.order.api;

import com.example.mq.common.RabbitConstants;
import com.example.mq.payment.PaymentApplication;
import com.rabbitmq.client.GetResponse;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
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
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Интеграция этапа 3: retry и DLQ на РЕАЛЬНОМ RabbitMQ (Testcontainers),
 * полный стек: order-service + payment-service (реальный, в этой же JVM).
 *
 * Сценарии:
 *  1. transient-ошибка (шлюз down) -> retry с backoff -> retry исчерпаны
 *     -> сообщение в DLQ с x-retry-count=3 и заголовком x-death;
 *     этап 6: платёж не сохраняется (вся обработка — в одной транзакции
 *     с маркером eventId — откатывается целиком), заказ CREATED;
 *  2. non-retryable ошибка (шлюз отклоняет) -> сразу в DLQ (x-retry-count=0);
 *     платёж FAILED, заказ CREATED.
 *
 * Чтобы прочитать сообщение из DLQ «до того, как его съест» DeadLetterListener,
 * на время проверки очередь orders.dlq паузим (rabbitmqctl pause_queue).
 *
 * Без Docker-демона тесты класса пропускаются автоматически.
 */
@EnabledIf("com.example.mq.order.test.DockerCondition#isDockerAvailable")
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class ReliabilityIntegrationTest {

    static final PostgreSQLContainer<?> PG = new PostgreSQLContainer<>("postgres:16-alpine")
            .withDatabaseName("orderdb")
            .withInitScript("test-postgres-init.sql");

    static final RabbitMQContainer RABBIT = new RabbitMQContainer("rabbitmq:3.13-management-alpine");

    static ConfigurableApplicationContext paymentApp;
    static String paymentBaseUrl;

    static {
        if (DockerClientFactory.instance().isDockerAvailable()) {
            PG.start();
            RABBIT.start();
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
    private RabbitTemplate rabbit;

    // ---------- сценарий 1: retry исчерпаны -> DLQ ----------

    @Test
    void transientError_exhaustsRetries_messageGoesToDlqWithRetryCount3() throws Exception {
        int dlqBefore = dlqCount();
        TestRestTemplate paymentRest = new TestRestTemplate();
        String orderId;
        try {
            pauseDlq();
            assertThat(paymentRest.exchange(paymentBaseUrl + "/internal/simulator/fail-all",
                    HttpMethod.POST, null, Void.class).getStatusCode().value()).isEqualTo(204);

            orderId = createOrder("reliability-transient");

            // доставки: 0 (сразу) -> retry 1s -> 2s -> 4s -> DLQ
            await().atMost(45, TimeUnit.SECONDS).pollInterval(500, TimeUnit.MILLISECONDS)
                    .until(() -> dlqCount() >= dlqBefore + 1);

            // мёртвое сообщение: то, что умерло ИЗ основной очереди,
            // с x-retry-count=3 (max) и служебным x-death от брокера
            GetResponse dead = readOneFromDlq();
            assertThat(dead).as("message in DLQ").isNotNull();
            Map<String, Object> headers = dead.getProps().getHeaders();
            assertThat(headers.get(RabbitConstants.RETRY_COUNT_HEADER)).isEqualTo(3);
            assertThat(headers.keySet()).contains("x-death");
            List<?> xDeath = (List<?>) headers.get("x-death");
            assertThat(xDeath).isNotEmpty();
            assertThat(new String(dead.getBody(), StandardCharsets.UTF_8)).contains(orderId);

            // состояние БД: этап 6 — платёжная транзакция откатилась целиком
            // (вместе с маркером eventId): строки платёжа нет вообще, заказ CREATED
            assertThat(paymentStatus(orderId)).isNull();
            assertThat(orderStatus(orderId)).isEqualTo("CREATED");
        } finally {
            paymentRest.exchange(paymentBaseUrl + "/internal/simulator/fail-all",
                    HttpMethod.DELETE, null, Void.class);
            unpauseDlq();
        }
    }

    // ---------- сценарий 2: non-retryable -> сразу DLQ ----------

    @Test
    void nonRetryableError_goesToDlqImmediately_paymentFailed() throws Exception {
        int dlqBefore = dlqCount();
        TestRestTemplate paymentRest = new TestRestTemplate();
        String orderId;
        try {
            pauseDlq();
            assertThat(paymentRest.exchange(paymentBaseUrl + "/internal/simulator/decline-all",
                    HttpMethod.POST, null, Void.class).getStatusCode().value()).isEqualTo(204);

            orderId = createOrder("reliability-declined");

            // повторять бессмысленно: первая же доставка -> DLQ
            await().atMost(10, TimeUnit.SECONDS).pollInterval(300, TimeUnit.MILLISECONDS)
                    .until(() -> dlqCount() >= dlqBefore + 1);

            GetResponse dead = readOneFromDlq();
            assertThat(dead).as("message in DLQ").isNotNull();
            // retry не применялись: счётчик не ставился
            assertThat(dead.getProps().getHeaders()
                    .get(RabbitConstants.RETRY_COUNT_HEADER)).isNull();
            assertThat(new String(dead.getBody(), StandardCharsets.UTF_8)).contains(orderId);

            assertThat(paymentStatus(orderId)).isEqualTo("FAILED");
            assertThat(orderStatus(orderId)).isEqualTo("CREATED");
        } finally {
            paymentRest.exchange(paymentBaseUrl + "/internal/simulator/decline-all",
                    HttpMethod.DELETE, null, Void.class);
            unpauseDlq();
        }
    }

    // ---------- хелперы ----------

    private String createOrder(String customerId) {
        ResponseEntity<Map> created = rest.postForEntity("/api/orders",
                body(Map.of("customerId", customerId, "amount", new BigDecimal("77.00"))),
                Map.class);
        assertThat(created.getStatusCode().value()).isEqualTo(201);
        return created.getBody().get("id").toString();
    }

    private int dlqCount() {
        return rabbit.execute(channel ->
                channel.queueDeclarePassive(RabbitConstants.DLQ)).getMessageCount();
    }

    private void pauseDlq() throws Exception {
        // AMQP-клиента RabbitMQ нет: паузим очередь через rabbitmqctl в контейнере.
        // Пока очередь paused, её consumer отключается — мёртвое сообщение можно
        // прочитать из теста «до того, как его съест» DeadLetterListener.
        RABBIT.execInContainer("rabbitmqctl", "pause_queue", RabbitConstants.DLQ);
    }

    private void unpauseDlq() throws Exception {
        RABBIT.execInContainer("rabbitmqctl", "resume_queue", RabbitConstants.DLQ);
    }

    private GetResponse readOneFromDlq() {
        // basicGet берёт сообщение прямо из очереди, минуя consumer — работает и на
        // paused-очереди (consumer-based receive на ней ничего не доставит).
        // autoAck=true: сообщение удаляется из DLQ — его уже проверили.
        return rabbit.execute(channel -> channel.basicGet(RabbitConstants.DLQ, true));
    }

    private String orderStatus(String orderId) {
        return rest.getForEntity("/api/orders/" + orderId, Map.class).getBody().get("status")
                .toString();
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

    private static HttpEntity<Map> body(Map<String, Object> payload) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        return new HttpEntity<>(payload, headers);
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
}
