package com.example.mq.tasks;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.example.mq.common.KafkaConstants;
import com.example.mq.order.OrderApplication;
import com.example.mq.payment.PaymentApplication;
import com.example.mq.tasks.test.KafkaOps;
import com.example.mq.tasks.test.ServiceApps;
import com.example.mq.tasks.test.Sql;
import com.example.mq.tasks.test.TaskContainers;
import com.example.mq.tasks.test.TestKafkaBroker;
import com.example.mq.tasks.test.TestPostgres;
import com.example.mq.tasks.test.TestProps;
import com.example.mq.tasks.test.Wait;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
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
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.Map;
import java.util.UUID;
import java.util.regex.Pattern;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Задача 23 CorrelationId (docs/learning-map.md): сквозной id сценария.
 *
 * <p>Проверки — НАПРЯМУЮ (Kafka + SQL + логи тестового процесса):
 * <ul>
 *   <li>POST /api/orders c заголовком X-Correlation-Id → тот же id в
 *       ответе (заголовок X-Correlation-Id);</li>
 *   <li>заголовок OrderCreated в orders.events x-correlation-id = тот же;</li>
 *   <li>заголовок PaymentCompleted в payments.events = тот же;</li>
 *   <li>SQL: orders.correlation_id = тот же;</li>
 *   <li>логи order-service несут cid (MDC — заголовок в паттерне или
 *       correlationId в сообщении, как в эталоне);</li>
 *   <li>без заголовка сервис сам генерирует UUID — клиенту всегда
 *       возвращается X-Correlation-Id.</li>
 * </ul>
 *
 * <p>Поднято: order-service (@SpringBootTest, Kafka-режим) +
 * payment-service (ServiceApps, Kafka-режим), общий Kafka + Postgres.
 */
@Disabled("Задача 23 CorrelationId: включите после выполнения (снять @Disabled — см. docs/learning-prompts.md)")
@Tag("task23")
@EnabledIf("com.example.mq.tasks.test.DockerCondition#isDockerAvailable")
@SpringBootTest(classes = OrderApplication.class,
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class Task23Test {

    static final ServiceApps APPS = new ServiceApps();
    static ConfigurableApplicationContext PAYMENT_APP;

    /** UUID, сгенерированный сервисом (для проверки «без клиентского заголовка»). */
    private static final Pattern UUID_PATTERN =
            Pattern.compile("^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}"
                    + "-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$");

    private ListAppender<ILoggingEvent> logAppender;

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry registry) {
        TestProps.db(registry, TaskContainers.pg("orderdb", "test-postgres-init.sql"), "orderdb");
        TestProps.kafka(registry, TaskContainers.kafka());
    }

    @Autowired
    private TestRestTemplate rest; // к order-service (вход)

    @BeforeAll
    static void startPayment() {
        TestPostgres pg = TaskContainers.pg("orderdb", "test-postgres-init.sql");
        TestKafkaBroker kafka = TaskContainers.kafka();
        PAYMENT_APP = APPS.start(PaymentApplication.class,
                TestProps.dbAndKafkaArgs(pg, "paymentdb", kafka));
    }

    @AfterAll
    static void tearDown() {
        APPS.close();
        TaskContainers.close();
    }

    /** Логгер-ловушка ROOT: лог test-app (order-service) должен нести cid. */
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
    void correlationId_propagates_response_header_events_db_logs() {
        TestPostgres pg = TaskContainers.pg("orderdb", "test-postgres-init.sql");
        TestKafkaBroker kafka = TaskContainers.kafka();
        String bootstrap = kafka.bootstrapServers();
        String cid = "cid-t23-" + UUID.randomUUID();

        // Вход: REST с клиентским X-Correlation-Id
        HttpHeaders headers = new HttpHeaders();
        headers.set("X-Correlation-Id", cid);
        ResponseEntity<Map> created = rest.exchange("/api/orders", org.springframework.http.HttpMethod.POST,
                new HttpEntity<>(orderRequest("t23-customer"), headers), Map.class);
        assertThat(created.getStatusCode().value())
                .as("POST /api/orders должен вернуть 201 (получено: %s, тело: %s)",
                        created.getStatusCode().value(), created.getBody())
                .isEqualTo(201);

        // 1) ответ: тот же id
        String responseCid = created.getHeaders().getFirst("X-Correlation-Id");
        assertThat(responseCid)
                .as("ответ POST /api/orders должен повторять клиентский X-Correlation-Id "
                        + "(задача 23: CorrelationIdFilter — заголовок в ответе + MDC; "
                        + "заглушка: пакет common/observation) — факт: %s", responseCid)
                .isEqualTo(cid);

        UUID orderId = UUID.fromString(String.valueOf(created.getBody().get("id")));

        // 2) НАПРЯМУЮ (Kafka): OrderCreated c x-correlation-id = cid
        try (KafkaConsumer<String, String> ordersReader = KafkaOps.consumer(
                bootstrap, "task23-verify-o-" + UUID.randomUUID())) {
            ConsumerRecord<String, String> createdRecord = KafkaOps.awaitRecord(ordersReader,
                    KafkaConstants.ORDERS_EVENTS_TOPIC, Duration.ofSeconds(30),
                    r -> orderId.equals(r.key())
                            && KafkaConstants.EVENT_ORDER_CREATED
                            .equals(KafkaOps.header(r, KafkaConstants.EVENT_TYPE_HEADER)));
            assertThat(createdRecord)
                    .as("в orders.events нет OrderCreated по заказу %s (задачи 10/17)",
                            orderId)
                    .isNotNull();
            assertThat(KafkaOps.header(createdRecord, KafkaConstants.CORRELATION_ID_HEADER))
                    .as("заголовок x-correlation-id у OrderCreated = клиентский cid "
                            + "(задача 23: publisher переносит correlationId из события "
                            + "в заголовок) — факт: %s",
                            KafkaOps.header(createdRecord, KafkaConstants.CORRELATION_ID_HEADER))
                    .isEqualTo(cid);
        }

        // 3) НАПРЯМУЮ (Kafka): PaymentCompleted c тем же x-correlation-id
        try (KafkaConsumer<String, String> paymentsReader = KafkaOps.consumer(
                bootstrap, "task23-verify-p-" + UUID.randomUUID())) {
            ConsumerRecord<String, String> paidRecord = KafkaOps.awaitRecord(paymentsReader,
                    KafkaConstants.PAYMENTS_EVENTS_TOPIC, Duration.ofSeconds(60),
                    r -> orderId.equals(r.key())
                            && KafkaConstants.EVENT_PAYMENT_COMPLETED
                            .equals(KafkaOps.header(r, KafkaConstants.EVENT_TYPE_HEADER)));
            assertThat(paidRecord)
                    .as("в payments.events нет PaymentCompleted по заказу %s (saga: "
                            + "задачи 10/15/17/18) — смотри логи payment-service",
                            orderId)
                    .isNotNull();
            assertThat(KafkaOps.header(paidRecord, KafkaConstants.CORRELATION_ID_HEADER))
                    .as("заголовок x-correlation-id у PaymentCompleted = тот же cid "
                            + "(задача 23: сквозной id сценария до конца) — факт: %s",
                            KafkaOps.header(paidRecord, KafkaConstants.CORRELATION_ID_HEADER))
                    .isEqualTo(cid);
        }

        // 4) НАПРЯМУЮ (SQL): orders.correlation_id = cid
        Wait.untilTrue(Duration.ofSeconds(10), Duration.ofMillis(500),
                () -> cid.equals(correlationIdOf(pg, orderId)),
                "orders.correlation_id заказа %s должен храниться = %s (факт: %s)",
                orderId, cid, correlationIdOf(pg, orderId));
        assertThat(correlationIdOf(pg, orderId))
                .as("orders.correlation_id = %s", cid)
                .isEqualTo(cid);

        // 5) логи order-service (test-app): строка с cid (MDC [cid:...] или поле)
        Wait.untilTrue(Duration.ofSeconds(10), Duration.ofMillis(500),
                () -> logsContain(cid),
                "логи order-service должны нести correlationId %s (задача 23: MDC — "
                        + "CorrelationIdFilter кладёт cid в MDC, лог-паттерн печатает "
                        + "[cid:...]; в learn — пакет common/observation заглушка). "
                        + "Проверяем test-app (order-service)", cid);
    }

    @Test
    void withoutClientHeader_serverGeneratesUuid_andEchoesIt() {
        // Без заголовка: сервис сам генерирует correlationId (UUID)
        ResponseEntity<Map> created = rest.postForEntity("/api/orders",
                orderRequest("t23-customer-2"), Map.class);
        assertThat(created.getStatusCode().value()).isEqualTo(201);
        String responseCid = created.getHeaders().getFirst("X-Correlation-Id");
        assertThat(responseCid)
                .as("без клиентского X-Correlation-Id сервис должен сам сгенерировать "
                        + "UUID и вернуть его в ответе (задача 23: CorrelationIdFilter) — "
                        + "факт: %s", responseCid)
                .isNotNull()
                .matches(UUID_PATTERN);

        UUID orderId = UUID.fromString(String.valueOf(created.getBody().get("id")));
        TestPostgres pg = TaskContainers.pg("orderdb", "test-postgres-init.sql");
        Wait.untilTrue(Duration.ofSeconds(10), Duration.ofMillis(500),
                () -> responseCid.equals(correlationIdOf(pg, orderId)),
                "orders.correlation_id заказа %s = сгенерированный %s (факт: %s)",
                orderId, responseCid, correlationIdOf(pg, orderId));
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

    private static String correlationIdOf(TestPostgres pg, UUID orderId) {
        return (String) Sql.one(pg.jdbcUrlFor("orderdb"), pg.username(), pg.password(),
                "SELECT correlation_id FROM orders WHERE id = ?", orderId);
    }
}
