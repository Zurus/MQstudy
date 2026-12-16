package com.example.mq.tasks;

import com.example.mq.common.EventEnvelopeCodec;
import com.example.mq.common.KafkaConstants;
import com.example.mq.common.OrderCreatedEvent;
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
import com.fasterxml.jackson.core.JsonProcessingException;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.Producer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIf;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Задача 14 KafkaRetryDlt (docs/learning-map.md): retry (bounded) и DLT —
 * битые и «вечные» сообщения не блокируют поток.
 *
 * <p>Сценарии (проверки — НАПРЯМУЮ через Kafka/SQL):
 * <ol>
 *   <li>INVALID_JSON: битая запись → DLT (x-dl-reason=INVALID_JSON...),
 *       следующая запись ТУ ЖЕ партиции обработана (нет head-of-line
 *       blocking);</li>
 *   <li>transient-сбой (simulator fail-all) → bounded retry (max-retries)
 *       → DLT (RETRY_EXHAUSTED), платежа нет (транзакции откатываются);</li>
 *   <li>non-retryable (simulator decline-all) → DLT (NON_RETRYABLE),
 *       платёж FAILED (commit noRollbackFor);</li>
 *   <li>в конце lag orders.events = 0 (оригинал ack'нут после подтверждения
 *       DLT).</li>
 * </ol>
 *
 * <p>Контракт DLT (эталон, KafkaConsumerPipeline.publishToDlt): ключ
 * сохранён, значение = исходный JSON, заголовки: исходные (кроме x-dl-*)
 * + x-dl-source-topic (orders.events) + x-dl-reason (код или «код: detail»).
 */
@Disabled("Задача 14 KafkaRetryDlt: включите после выполнения (снять @Disabled — см. docs/learning-prompts.md)")
@Tag("task14")
@EnabledIf("com.example.mq.tasks.test.DockerCondition#isDockerAvailable")
@SpringBootTest(classes = OrderApplication.class,
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class Task14Test {

    static final ServiceApps APPS = new ServiceApps();
    static ConfigurableApplicationContext PAYMENT_APP;

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry registry) {
        TestProps.db(registry, TaskContainers.pg("orderdb", "test-postgres-init.sql"), "orderdb");
        TestProps.kafka(registry, TaskContainers.kafka());
    }

    @Autowired
    private TestRestTemplate rest; // к order-service (вход)
    private final TestRestTemplate paymentRest = new TestRestTemplate();

    @BeforeAll
    static void startPayment() {
        TestPostgres pg = TaskContainers.pg("orderdb", "test-postgres-init.sql");
        TestKafkaBroker kafka = TaskContainers.kafka();
        // быстрый bounded retry: DLT достигается за секунды, а не минуты
        PAYMENT_APP = APPS.start(PaymentApplication.class,
                TestProps.dbAndKafkaArgs(pg, "paymentdb", kafka,
                        "--app.mq.retry.backoff-base=100ms",
                        "--app.mq.retry.max-retries=2"));
    }

    @AfterAll
    static void tearDown() {
        APPS.close();
        TaskContainers.close();
    }

    @Test
    void retryDlt_invalidJsonRetryExhaustedNonRetryable() {
        TestPostgres pg = TaskContainers.pg("orderdb", "test-postgres-init.sql");
        TestKafkaBroker kafka = TaskContainers.kafka();
        String bootstrap = kafka.bootstrapServers();
        EventEnvelopeCodec codec = new EventEnvelopeCodec(EventEnvelopeCodec.defaultMapper());

        try (Admin admin = KafkaOps.admin(bootstrap);
             Producer<String, String> producer = KafkaOps.producer(bootstrap);
             KafkaConsumer<String, String> dltReader = KafkaOps.consumer(
                     bootstrap, "task14-dlt-" + UUID.randomUUID())) {

            // 1) INVALID_JSON: битая запись → DLT; следующая запись той же
            //    партиции (partition 0) обработана — нет head-of-line blocking
            UUID poisonId = UUID.randomUUID();
            String poisonValue = "not-a-json{{{";
            KafkaOps.send(producer, KafkaConstants.ORDERS_EVENTS_TOPIC, 0,
                    poisonId.toString(), poisonValue,
                    Map.of(KafkaConstants.EVENT_TYPE_HEADER, KafkaConstants.EVENT_ORDER_CREATED));

            UUID nextId = UUID.randomUUID();
            String nextValue;
            try {
                nextValue = codec.encode(KafkaConstants.EVENT_ORDER_CREATED,
                        OrderCreatedEvent.forOrder(nextId, "t14-customer", new BigDecimal("50.00"),
                                "product-1", 1, null));
            } catch (JsonProcessingException e) {
                throw new IllegalStateException(
                        "тестовый код: не удалось закодировать OrderCreatedEvent", e);
            }
            KafkaOps.send(producer, KafkaConstants.ORDERS_EVENTS_TOPIC, 0,
                    nextId.toString(), nextValue,
                    Map.of(KafkaConstants.EVENT_TYPE_HEADER, KafkaConstants.EVENT_ORDER_CREATED));

            ConsumerRecord<String, String> dl1 = KafkaOps.awaitRecord(dltReader,
                    KafkaConstants.ORDERS_EVENTS_DLT, Duration.ofSeconds(40),
                    r -> poisonId.toString().equals(r.key()));
            assertThat(dl1)
                    .as("битая запись (INVALID_JSON, key=%s) не попала в DLT %s: "
                            + "consumer pipeline должен отправить невалидный JSON в DLT с "
                            + "причиной INVALID_JSON (задача 14) — смотри логи payment-service",
                            poisonId, KafkaConstants.ORDERS_EVENTS_DLT)
                    .isNotNull();
            assertThat(dl1.key())
                    .as("ключ DLT-записи должен сохраниться (factual: %s)", dl1.key())
                    .isEqualTo(poisonId.toString());
            assertThat(dl1.value())
                    .as("значение DLT-записи — исходный JSON сообщения")
                    .isEqualTo(poisonValue);
            assertThat(KafkaOps.header(dl1, KafkaConstants.DL_REASON_HEADER))
                    .as("x-dl-reason должен начинаться с INVALID_JSON (factual: %s)",
                            KafkaOps.header(dl1, KafkaConstants.DL_REASON_HEADER))
                    .startsWith("INVALID_JSON");
            assertThat(KafkaOps.header(dl1, KafkaConstants.DL_SOURCE_TOPIC_HEADER))
                    .as("x-dl-source-topic должен быть orders.events (factual: %s)",
                            KafkaOps.header(dl1, KafkaConstants.DL_SOURCE_TOPIC_HEADER))
                    .isEqualTo(KafkaConstants.ORDERS_EVENTS_TOPIC);

            Wait.untilTrue(Duration.ofSeconds(30), Duration.ofMillis(500),
                    () -> "COMPLETED".equals(paymentStatus(pg, nextId)),
                    "запись ПОСЛЕ битой в той же партиции (key=%s) не обработана — "
                            + "head-of-line блокировка: битая запись должна уйти в DLT и "
                            + "быть ack'нута, следующая — обработана (задача 14) — "
                            + "смотри логи payment-service", nextId);

            // 2) transient-сбой: fail-all → bounded retry (max-retries) → DLT
            //    (RETRY_EXHAUSTED), платежа нет (транзакции откатываются)
            simulatorPost("/internal/simulator/fail-all");
            try {
                UUID transientId = createOrder();
                ConsumerRecord<String, String> dl2 = KafkaOps.awaitRecord(dltReader,
                        KafkaConstants.ORDERS_EVENTS_DLT, Duration.ofSeconds(60),
                        r -> transientId.toString().equals(r.key()));
                assertThat(dl2)
                        .as("запись с transient-сбоем (key=%s) не ушла в DLT после "
                                + "bounded retry: pipeline должен повторить попытку "
                                + "(app.mq.retry.max-retries) и отправить в DLT с причиной "
                                + "RETRY_EXHAUSTED (задача 14) — смотри логи payment-service",
                        transientId)
                        .isNotNull();
                assertThat(KafkaOps.header(dl2, KafkaConstants.DL_REASON_HEADER))
                        .as("x-dl-reason должен начинаться с RETRY_EXHAUSTED (factual: %s)",
                                KafkaOps.header(dl2, KafkaConstants.DL_REASON_HEADER))
                        .startsWith("RETRY_EXHAUSTED");
                assertThat(paymentCount(pg, transientId))
                        .as("transient-сбои откатываются — платежа быть не должно")
                        .isEqualTo(0);
            } finally {
                simulatorDelete("/internal/simulator/fail-all");
            }

            // 3) non-retryable: decline-all → DLT (NON_RETRYABLE), платёж FAILED
            simulatorPost("/internal/simulator/decline-all");
            try {
                UUID declineId = createOrder();
                ConsumerRecord<String, String> dl3 = KafkaOps.awaitRecord(dltReader,
                        KafkaConstants.ORDERS_EVENTS_DLT, Duration.ofSeconds(60),
                        r -> declineId.toString().equals(r.key()));
                assertThat(dl3)
                        .as("запись с non-retryable сбоем (key=%s) не ушла в DLT: "
                                + "NonRetryableException не ретраится — сразу DLT с причиной "
                                + "NON_RETRYABLE (задача 14) — смотри логи payment-service",
                        declineId)
                        .isNotNull();
                assertThat(KafkaOps.header(dl3, KafkaConstants.DL_REASON_HEADER))
                        .as("x-dl-reason должен начинаться с NON_RETRYABLE (factual: %s)",
                                KafkaOps.header(dl3, KafkaConstants.DL_REASON_HEADER))
                        .startsWith("NON_RETRYABLE");
                Wait.untilTrue(Duration.ofSeconds(15), Duration.ofMillis(500),
                        () -> "FAILED".equals(paymentStatus(pg, declineId)),
                        "non-retryable сбой: платёж должен стать FAILED "
                                + "(commit noRollbackFor — факт, а не откат)");
                assertThat(paymentCount(pg, declineId))
                        .as("ровно 1 платёж (FAILED)")
                        .isEqualTo(1);
            } finally {
                simulatorDelete("/internal/simulator/decline-all");
            }

            // 4) оригиналы ack'нуты после подтверждения DLT: lag вернулся к 0
            Wait.untilTrue(Duration.ofSeconds(30), Duration.ofMillis(500),
                    () -> lag(admin) == 0,
                    "lag orders.events не вернулся к 0 (factual: %s): оригинал "
                            + "(и ушедший в DLT) должен быть ack'нут после подтверждения "
                            + "DLT (задача 14) — смотри логи payment-service",
                    lag(admin));
        }
    }

    private UUID createOrder() {
        ResponseEntity<Map> created = rest.postForEntity("/api/orders",
                orderRequest("t14-customer-" + UUID.randomUUID(), new BigDecimal("100.00")),
                Map.class);
        assertThat(created.getStatusCode().value())
                .as("POST /api/orders должен вернуть 201 (получено: %s, тело: %s)",
                        created.getStatusCode().value(), created.getBody())
                .isEqualTo(201);
        return UUID.fromString(String.valueOf(created.getBody().get("id")));
    }

    private void simulatorPost(String path) {
        paymentRest.postForEntity(
                ServiceApps.baseUrl(PAYMENT_APP) + path, null, Void.class);
    }

    private void simulatorDelete(String path) {
        paymentRest.delete(ServiceApps.baseUrl(PAYMENT_APP) + path);
    }

    private static long lag(Admin admin) {
        Long lag = KafkaOps.totalLag(admin, KafkaConstants.PAYMENTS_CONSUMER_GROUP,
                KafkaConstants.ORDERS_EVENTS_TOPIC);
        return lag == null ? -1 : lag;
    }

    private static String paymentStatus(TestPostgres pg, UUID orderId) {
        return (String) Sql.one(pg.jdbcUrlFor("paymentdb"), pg.username(), pg.password(),
                "SELECT status FROM payments WHERE order_id = ?", orderId);
    }

    private static int paymentCount(TestPostgres pg, UUID orderId) {
        return Sql.count(pg.jdbcUrlFor("paymentdb"), pg.username(), pg.password(),
                "SELECT count(*) FROM payments WHERE order_id = ?", orderId);
    }

    private static Map<String, Object> orderRequest(String customerId, BigDecimal amount) {
        return Map.of("customerId", customerId, "amount", amount,
                "productId", "product-1", "quantity", 1);
    }
}
