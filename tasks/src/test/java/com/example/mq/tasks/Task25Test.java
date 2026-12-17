package com.example.mq.tasks;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.example.mq.order.OrderApplication;
import com.example.mq.payment.PaymentApplication;
import com.example.mq.tasks.test.Prom;
import com.example.mq.tasks.test.ServiceApps;
import com.example.mq.tasks.test.Sql;
import com.example.mq.tasks.test.TaskContainers;
import com.example.mq.tasks.test.TestKafkaBroker;
import com.example.mq.tasks.test.TestPostgres;
import com.example.mq.tasks.test.TestProps;
import com.example.mq.tasks.test.Wait;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIf;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Задача 25 Observability (docs/learning-map.md): сквозной correlationId +
 * задержки в метриках (E2E-наблюдаемость).
 *
 * <p>Проверки — НАПРЯМУЮ (prometheus-эндпоинт + логи + SQL):
 * <ul>
 *   <li>POST /api/orders c X-Correlation-Id → ответ с тем же id + [cid]
 *       в логах order-service (MDC) — связка задачи 23;</li>
 *   <li>payment-service: mq.consumer.e2e.latency (timer — от occurredAt
 *       события до обработки) и mq.consumer.process.time (timer — время
 *       бизнес-обработки) присутствуют и корректны: count > 0,
 *       средний e2e.latency разумный (&lt; 60 с — occurredAt свежий).</li>
 * </ul>
 *
 * <p>Промetheus/Grafana (docker-compose, профиль observability) — ручная
 * самопроверка, в тест не входит.
 *
 * <p>Поднято: order-service (@SpringBootTest) + payment-service
 * (ServiceApps), Kafka + Postgres.
 */
@Disabled("Задача 25 Observability: включите после выполнения (снять @Disabled — см. docs/learning-prompts.md)")
@Tag("task25")
@EnabledIf("com.example.mq.tasks.test.DockerCondition#isDockerAvailable")
@SpringBootTest(classes = OrderApplication.class,
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class Task25Test {

    static final ServiceApps APPS = new ServiceApps();
    static ConfigurableApplicationContext PAYMENT_APP;

    private ListAppender<ILoggingEvent> logAppender;

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry registry) {
        TestProps.db(registry, TaskContainers.pg("orderdb", "test-postgres-init.sql"), "orderdb");
        TestProps.kafka(registry, TaskContainers.kafka());
    }

    @Autowired
    private TestRestTemplate rest; // к order-service (вход + prometheus)

    @BeforeAll
    static void startPayment() {
        TestPostgres pg = TaskContainers.pg("orderdb", "test-postgres-init.sql");
        TestKafkaBroker kafka = TaskContainers.kafka();
        PAYMENT_APP = APPS.start(PaymentApplication.class,
                TestProps.dbAndKafkaArgs(pg, "paymentdb", kafka,
                        "--app.mq.metrics.sampler-interval=500"));
    }

    @AfterAll
    static void tearDown() {
        APPS.close();
        TaskContainers.close();
    }

    @BeforeEach
    void attachLogAppender() {
        Logger root = (Logger) LoggerFactory.getLogger(Logger.ROOT_LOGGER_NAME);
        logAppender = new ListAppender<>();
        logAppender.start();
        root.addAppender(logAppender);
    }

    @AfterEach
    void detachLogAppender() {
        if (logAppender != null) {
            ((Logger) LoggerFactory.getLogger(Logger.ROOT_LOGGER_NAME))
                    .detachAppender(logAppender);
            logAppender.stop();
            logAppender = null;
        }
    }

    @Test
    void e2e_correlationInResponseAndLogs_latencyAndProcessTimeMetrics() {
        TestPostgres pg = TaskContainers.pg("orderdb", "test-postgres-init.sql");
        String cid = "cid-t25-" + UUID.randomUUID();

        // 1) вход с клиентским cid: ответ + лог
        HttpHeaders headers = new HttpHeaders();
        headers.set("X-Correlation-Id", cid);
        ResponseEntity<Map> created = rest.exchange("/api/orders", HttpMethod.POST,
                new HttpEntity<>(orderRequest("t25-customer"), headers), Map.class);
        assertThat(created.getStatusCode().value())
                .as("POST /api/orders должен вернуть 201 (получено: %s)",
                        created.getStatusCode().value())
                .isEqualTo(201);
        assertThat(created.getHeaders().getFirst("X-Correlation-Id"))
                .as("ответ должен повторять клиентский X-Correlation-Id (задача 23: "
                        + "CorrelationIdFilter)")
                .isEqualTo(cid);
        Wait.untilTrue(Duration.ofSeconds(10), Duration.ofMillis(500),
                () -> logsContain(cid),
                "логи order-service должны нести cid %s (задача 23: MDC) — "
                        + "E2E-наблюдаемость начинается с ответа и логов", cid);

        UUID orderId = UUID.fromString(String.valueOf(created.getBody().get("id")));

        // 2) E2E до обработки payment-service
        Wait.untilTrue(Duration.ofSeconds(60), Duration.ofSeconds(1),
                () -> "COMPLETED".equals(paymentStatus(pg, orderId)),
                "платёж заказа %s не стал COMPLETED (задачи 10/15/17/18) — "
                        + "смотри логи payment-service", orderId);

        // 3) метрики payment-service: process.time и e2e.latency
        String paymentProm = rest.getForObject(
                ServiceApps.baseUrl(PAYMENT_APP) + "/actuator/prometheus", String.class);

        double processCount = Prom.sum(paymentProm,
                "mq_consumer_process_time_seconds_count",
                Map.of("service", "payment-service"));
        assertThat(processCount)
                .as("mq_consumer_process_time_seconds_count (timer mq.consumer.process.time) "
                        + "должно быть >= 1: время бизнес-обработки события (задача 25: "
                        + "ConsumerMetrics.process.time — timer вокруг handler'а в "
                        + "KafkaConsumerPipeline) — факт: %.2f", processCount)
                .isGreaterThanOrEqualTo(1);

        double e2eCount = Prom.sum(paymentProm,
                "mq_consumer_e2e_latency_seconds_count",
                Map.of("service", "payment-service"));
        double e2eSum = Prom.sum(paymentProm,
                "mq_consumer_e2e_latency_seconds_sum",
                Map.of("service", "payment-service"));
        assertThat(e2eCount)
                .as("mq_consumer_e2e_latency_seconds_count (timer mq.consumer.e2e.latency) "
                        + "должно быть >= 1: задержка от occurredAt события до обработки "
                        + "(задача 25: ConsumerMetrics.e2e.latency — от occurredAt в "
                        + "конверте) — факт: %.2f", e2eCount)
                .isGreaterThanOrEqualTo(1);
        assertThat(e2eCount > 0 && e2eSum / e2eCount < 60)
                .as("средний e2e.latency должен быть разумным (< 60 с): occurredAt у "
                        + "опубликованных событий свежий, а брокер и consumer живые "
                        + "(сумма %.2f, count %.2f)", e2eSum, e2eCount)
                .isTrue();
    }

    // ============================ ХЕЛПЕРЫ ============================

    private boolean logsContain(String cid) {
        return logAppender.list.stream()
                .filter(e -> e.getLevel() != null && e.getLevel().isGreaterOrEqual(Level.INFO))
                .anyMatch(e -> e.getFormattedMessage().contains(cid));
    }

    private static Map<String, Object> orderRequest(String customerId) {
        return Map.of("customerId", customerId, "amount", new BigDecimal("100.00"),
                "productId", "product-1", "quantity", 1);
    }

    private static String paymentStatus(TestPostgres pg, UUID orderId) {
        return (String) Sql.one(pg.jdbcUrlFor("paymentdb"), pg.username(), pg.password(),
                "SELECT status FROM payments WHERE order_id = ?", orderId);
    }
}
