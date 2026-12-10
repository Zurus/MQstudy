package com.example.mq.payment.api;

import com.example.mq.common.KafkaConstants;
import com.example.mq.common.OrderCreatedEvent;
import com.example.mq.common.metrics.ConsumerMetrics;
import com.example.mq.common.resilience.CircuitBreaker;
import com.example.mq.payment.PaymentApplication;
import com.example.mq.payment.resilience.GatewayResilience;
import com.example.mq.payment.simulator.PaymentSimulator;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIf;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * E2E-тест этапа 14 на реальном Kafka + Postgres (Testcontainers):
 * 1 000 заказов через ЖИВОЙ payment-service (Kafka listener ->
 * GatewayResilience -> платёж -> БД) с включённой защитой зависимостей
 * (rate limiter + circuit breaker — как в Kafka-профиле).
 *
 * <p>Проверки (задача этапа: «нагрузочный сценарий 1 000 заказов,
 * медленный payment-service, несколько consumer'ов, несколько партиций»,
 * метрики throughput/latency/lag/DB pool):
 * <ol>
 *   <li><b>Без потерь:</b> все 1 000 платежей COMPLETED (backpressure:
 *       медленный consumer не теряет, backlog копится в Kafka);</li>
 *   <li><b>Lag:</b> backlog копился (maxLag > 0), в конце рассосался
 *       (lag == 0) — consumer догнал;</li>
 *   <li><b>Latency:</b> e2e latency (от occurredAt до обработки)
 *       измерена по всем 1 000 событиям (mq.consumer.e2e.latency);</li>
 *   <li><b>Rate limiting:</b> лимит 100 permits/s реально дросселирует
 *       consumer'ов (mq.consumer.rate-limit.wait > 0, поток растянут);</li>
 *   <li><b>Circuit breaker:</b> здоровый шлюз — breaker остаётся CLOSED
 *       (decline/сбои «шлюза жив» не должны открывать circuit);</li>
 *   <li><b>DLT пуст</b> (без реальных сбоев ничего не должно упасть);</li>
 *   <li><b>DB pool:</b> HikariCP-метрики на месте (пул отслеживается,
 *       concurrency x max-poll.records ограничен пулом).</li>
 * </ol>
 *
 * <p>Без Docker-демона класс пропускается (DockerCondition).
 */
@EnabledIf("com.example.mq.payment.test.DockerCondition#isDockerAvailable")
class LoadIntegrationTest {

    static final PostgreSQLContainer<?> PG =
            new PostgreSQLContainer<>("postgres:16-alpine").withDatabaseName("paymentdb");

    static final KafkaContainer KAFKA = new KafkaContainer(
            DockerImageName.parse("apache/kafka:3.7.0"));

    static ConfigurableApplicationContext app;
    static Producer<String, String> producer;
    static ConsumerMetrics metrics;
    static PaymentSimulator simulator;
    static GatewayResilience resilience;

    static final ObjectMapper MAPPER = new ObjectMapper()
            .findAndRegisterModules()
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);

    /** 1 000 заказов — размер нагрузки из задания этапа. */
    static final int LOAD_SIZE = 1000;

    /** Шлюз «думает» 10 мс — медленный payment-service. */
    static final long GATEWAY_DELAY_MS = 10;

    /** Лимит на шлюз: 100 permits/s — дросселирует 2 потока по ~100/s. */
    static final double RATE_LIMIT_PERMITS = 100;

    static {
        if (DockerClientFactory.instance().isDockerAvailable()) {
            PG.start();
            KAFKA.start();

            app = new SpringApplicationBuilder(PaymentApplication.class)
                    .web(WebApplicationType.SERVLET)
                    .run(
                            "--server.port=0",
                            "--app.rabbitmq.enabled=false",
                            "--app.kafka.enabled=true",
                            "--spring.kafka.bootstrap-servers=" + KAFKA.getBootstrapServers(),
                            "--spring.datasource.url=" + PG.getJdbcUrl().replace("/postgres", "/paymentdb"),
                            "--spring.datasource.username=" + PG.getUsername(),
                            "--spring.datasource.password=" + PG.getPassword(),
                            // backpressure (этап 8E): ограниченный параллелизм
                            "--app.mq.consumer.kafka.concurrency=2",
                            "--app.mq.consumer.kafka.max-poll-records=50",
                            // Этап 14: защита зависимостей (как в Kafka-профиле,
                            // но лимит выше, чтобы 1000 заказов уложились в таймаут)
                            "--app.mq.rate-limit.enabled=true",
                            "--app.mq.rate-limit.permits-per-second=" + RATE_LIMIT_PERMITS,
                            "--app.mq.rate-limit.burst-capacity=20",
                            "--app.mq.circuit-breaker.enabled=true",
                            "--app.mq.circuit-breaker.open-duration=5s",
                            // быстрый bounded retry, lag — чаще
                            "--app.mq.retry.backoff-base=100ms",
                            "--app.mq.retry.max-retries=2",
                            "--app.mq.metrics.sampler-interval=500",
                            "--logging.level.root=WARN");

            metrics = app.getBean(ConsumerMetrics.class);
            simulator = app.getBean(PaymentSimulator.class);
            resilience = app.getBean(GatewayResilience.class);

            Map<String, Object> props = new HashMap<>();
            props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
            props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
            props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
            props.put(ProducerConfig.ACKS_CONFIG, "all");
            producer = new KafkaProducer<>(props);
        }
    }

    @AfterAll
    static void shutdown() {
        if (simulator != null) {
            simulator.clearSlowDown();
            simulator.clearGatewayDown();
        }
        if (producer != null) {
            producer.close();
        }
        if (app != null) {
            app.close();
        }
        if (KAFKA.isRunning()) {
            KAFKA.stop();
        }
        if (PG.isRunning()) {
            PG.stop();
        }
    }

    // ============================ ТЕСТЫ ============================

    /**
     * 1000 заказов, медленный шлюз (10 мс), rate limit 100/s, breaker вкл.
     *
     * <p>Медленный consumer не успевает за producer'ом: backlog копится
     * (lag > 0) — это backpressure, а не потеря. Затем consumer
     * догоняет (lag -> 0), все 1 000 платежей COMPLETED.
     */
    @Test
    void load1000Orders_slowConsumer_noLoss_backlogDrains_resilienceActive()
            throws Exception {
        List<UUID> orderIds = new ArrayList<>(LOAD_SIZE);
        for (int i = 0; i < LOAD_SIZE; i++) {
            orderIds.add(UUID.randomUUID());
        }

        simulator.slowDown(GATEWAY_DELAY_MS);
        try {
            long start = System.currentTimeMillis();
            long maxLagSeen = 0;
            // публикуем весь поток, параллельно наблюдая рост lag
            for (UUID orderId : orderIds) {
                OrderCreatedEvent event = OrderCreatedEvent.forOrder(
                        orderId, "cust-load", new BigDecimal("100.00"),
                        "product-load", 1, "corr-load");
                produce(KafkaConstants.ORDERS_EVENTS_TOPIC, orderId.toString(),
                        KafkaConstants.EVENT_ORDER_CREATED, MAPPER.writeValueAsString(event));
            }

            // ждём, пока все платежи COMPLETED; по пути фиксируем пик lag
            long deadline = System.currentTimeMillis() + 180_000;
            while (System.currentTimeMillis() < deadline
                    && ourCompletedCount(orderIds) < LOAD_SIZE) {
                maxLagSeen = Math.max(maxLagSeen, metrics.totalLag());
                Thread.sleep(200);
            }
            long durationMs = System.currentTimeMillis() - start;
            maxLagSeen = Math.max(maxLagSeen, metrics.totalLag());

            // (1) ни одно сообщение не потеряно
            assertThat(ourCompletedCount(orderIds))
                    .as("все 1000 заказов обработаны (потерь нет)")
                    .isEqualTo(LOAD_SIZE);

            // (2) backlog копился, пока consumer не успевал...
            assertThat(maxLagSeen)
                    .as("lag рос: медленный consumer не успевал за producer'ом")
                    .isGreaterThanOrEqualTo(1);
            // ...и рассосался: consumer догнал
            await().atMost(20, TimeUnit.SECONDS).pollInterval(300, TimeUnit.MILLISECONDS)
                    .until(() -> metrics.totalLag() == 0);

            // (3) e2e latency: от occurredAt (публикация) до обработки —
            // по всем 1000 событиям, среднее > 0 (поток реально копился)
            Timer e2e = metrics.registry()
                    .get("mq.consumer.e2e.latency").tag("service", "payment-service").timer();
            assertThat(e2e.count())
                    .as("e2e latency измерена по всем событиям")
                    .isGreaterThanOrEqualTo(LOAD_SIZE);
            assertThat(e2e.mean(java.util.concurrent.TimeUnit.MILLISECONDS))
                    .as("средняя e2e latency положительна (backlog ждал)")
                    .isPositive();

            // (4) rate limiting: лимит 100/s реально дросселировал —
            // 1000 заказов при ~100/s растянуты в минимум ~9-10 секунд
            // (без лимитера 2 потока x 10 мс сделали бы ~10 с работы шлюза,
            // но без ожидания токенов; waited > 0 — прямое доказательство)
            Timer rlWait = metrics.registry()
                    .get("mq.consumer.rate-limit.wait").tag("service", "payment-service").timer();
            assertThat(rlWait.count())
                    .as("consumer'ы ждали токены rate limiter'а")
                    .isPositive();
            assertThat(durationMs)
                    .as("поток дросселирован: не быстрее чем ~1000/100 + burst")
                    .isGreaterThanOrEqualTo(7000);

            // (5) circuit breaker: шлюз здоров (decline'ов нет) — CLOSED
            assertThat(resilience.circuitBreaker().state())
                    .as("breaker не открылся: здоровый шлюз — не сбой")
                    .isEqualTo(CircuitBreaker.State.CLOSED);

            // (6) DLT пуст: без реальных сбоев ничего не должно упасть
            await().atMost(10, TimeUnit.SECONDS)
                    .untilAsserted(() ->
                            assertThat(countAllRecords(KafkaConstants.ORDERS_EVENTS_DLT))
                                    .as("DLT пуста").isZero());

            // (7) DB pool: метрики HikariCP на месте (пул отслеживается)
            assertThat(metrics.registry().find("hikaricp.connections.active")
                    .gauge()).as("HikariCP active-метрика существует").isNotNull();
            assertThat(metrics.registry().find("hikaricp.connections")
                    .gauge()).as("HikariCP pool-метрика существует").isNotNull();

            System.out.println("[load1000] duration=" + durationMs + " ms, "
                    + "maxLag=" + maxLagSeen + ", e2eMean="
                    + String.format("%.0f", e2e.mean(java.util.concurrent.TimeUnit.MILLISECONDS))
                    + " ms, rlWaitedTotal="
                    + String.format("%.0f", rlWait.totalTime(java.util.concurrent.TimeUnit.MILLISECONDS))
                    + " ms");
        } finally {
            simulator.clearSlowDown();
        }
    }

    // ============================ ХЕЛПЕРЫ ============================

    private static void produce(String topic, String key, String type, String value)
            throws Exception {
        ProducerRecord<String, String> rec = new ProducerRecord<>(topic, key, value);
        rec.headers().add(KafkaConstants.EVENT_TYPE_HEADER,
                type.getBytes(StandardCharsets.UTF_8));
        producer.send(rec).get(10, TimeUnit.SECONDS);
    }

    private static int ourCompletedCount(List<UUID> orderIds) {
        StringBuilder in = new StringBuilder();
        for (int i = 0; i < orderIds.size(); i++) {
            if (i > 0) {
                in.append(", ");
            }
            in.append("?");
        }
        try (Connection c = DriverManager.getConnection(jdbcUrl(),
                PG.getUsername(), PG.getPassword());
             PreparedStatement ps = c.prepareStatement(
                     "SELECT count(*) FROM payments WHERE status = 'COMPLETED' "
                             + "AND order_id IN (" + in + ")")) {
            for (int i = 0; i < orderIds.size(); i++) {
                ps.setObject(i + 1, orderIds.get(i));
            }
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getInt(1) : 0;
            }
        } catch (Exception e) {
            throw new AssertionError("Cannot query paymentdb", e);
        }
    }

    /** Количество ВСЕХ записей в топике (своей fresh consumer group). */
    private static int countAllRecords(String topic) {
        Map<String, Object> props = new HashMap<>();
        props.put(org.apache.kafka.clients.consumer.ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
                KAFKA.getBootstrapServers());
        props.put(org.apache.kafka.clients.consumer.ConsumerConfig.GROUP_ID_CONFIG,
                "it-load-count-" + UUID.randomUUID());
        props.put(org.apache.kafka.clients.consumer.ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
                StringSerializer.class.getName());
        props.put(org.apache.kafka.clients.consumer.ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
                StringSerializer.class.getName());
        props.put(org.apache.kafka.clients.consumer.ConsumerConfig.AUTO_OFFSET_RESET_CONFIG,
                "earliest");
        props.put(org.apache.kafka.clients.consumer.ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG,
                false);
        int count = 0;
        long deadline = System.currentTimeMillis() + 5000;
        try (org.apache.kafka.clients.consumer.KafkaConsumer<String, String> consumer =
                     new org.apache.kafka.clients.consumer.KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(topic));
            while (System.currentTimeMillis() < deadline) {
                var recs = consumer.poll(java.time.Duration.ofMillis(500));
                count += recs.count();
                if (recs.isEmpty()) {
                    break;
                }
            }
        }
        return count;
    }

    private static String jdbcUrl() {
        return PG.getJdbcUrl().replace("/postgres", "/paymentdb");
    }
}
