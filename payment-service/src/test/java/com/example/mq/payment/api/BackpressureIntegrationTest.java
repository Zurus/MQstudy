package com.example.mq.payment.api;

import com.example.mq.common.KafkaConstants;
import com.example.mq.common.OrderCreatedEvent;
import com.example.mq.common.metrics.ConsumerMetrics;
import com.example.mq.payment.PaymentApplication;
import com.example.mq.payment.simulator.PaymentSimulator;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIf;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;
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
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * E2E-тест этапа 8E (backpressure, конкурентность, «нагрузка») на реальном
 * Kafka (Testcontainers): медленный consumer, остановка/восстановление
 * consumer'а, повторная доставка, рост lag и error rate в метриках.
 *
 * <p>Сценарий (см. README «Этап 8E: нагрузочный сценарий»):
 * <ol>
 *   <li><b>Медленный consumer, без потерь.</b> Шлюз замедлен
 *       ({@code /internal/simulator/slowdown} -> 50 мс/платёж), публикуем
 *       большой поток OrderCreated. Пока consumer не успевает, lag РАСТЕТ
 *       (mq.consumer.lag > 0) — backpressure: сообщения копятся в Kafka,
 *       а не теряются. После того как consumer обработал всё, lag
 *       возвращается к 0. Ни одно сообщение не потеряно.</li>
 *   <li><b>Остановка consumer'а, без потерь.</b> Останавливаем listener
 *       (эквивалент «упал процесс/ребаланс»), публикуем новые события.
 *       Lag продолжает расти (endOffset - committedOffset). Запускаем
 *       consumer обратно — все накопленные сообщения доставлены повторно
 *       (at-least-once) и обработаны: ни одного не потеряно.</li>
 *   <li><b>Повторная доставка не создаёт дублей.</b> Одно и то же событие
 *       (один eventId) доставлено несколько раз — ровно один платёж,
 *       один маркер, один PaymentCompleted (идемпотентность, этап 6).</li>
 *   <li><b>Сбой шлюза виден в метриках.</b> gatewayDown: все события после
 *       bounded retry уходят в DLT, mq.consumer.errors и
 *       mq.consumer.error.rate растут (error rate — «что происходит
 *       сейчас», a не только накопленный total).</li>
 * </ol>
 *
 * <p>Без Docker-демона класс пропускается (DockerCondition).
 */
@EnabledIf("com.example.mq.payment.test.DockerCondition#isDockerAvailable")
class BackpressureIntegrationTest {

    static final PostgreSQLContainer<?> PG =
            new PostgreSQLContainer<>("postgres:16-alpine").withDatabaseName("paymentdb");

    static final KafkaContainer KAFKA = new KafkaContainer(
            DockerImageName.parse("apache/kafka:3.7.0"));

    static ConfigurableApplicationContext app;
    static Producer<String, String> producer;
    static ConsumerMetrics metrics;
    static PaymentSimulator simulator;
    static KafkaListenerEndpointRegistry listenerRegistry;

    static final ObjectMapper MAPPER = new ObjectMapper()
            .findAndRegisterModules()
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);

    /** Замедление «платёжного шлюза», мс/платёж — учебный медленный consumer. */
    static final long GATEWAY_DELAY_MS = 50;

    /** Размер «нагрузки» в тесте 1 (в README-сценарии — 1000; здесь — ускорено). */
    static final int LOAD_SIZE = 150;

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
                            // быстрый bounded retry, чтобы error-сценарий не тянулся
                            "--app.mq.retry.backoff-base=100ms",
                            "--app.mq.retry.max-retries=2",
                            // выборка lag раз в 500мс — тесты видят рост/падение lag
                            "--app.mq.metrics.sampler-interval=500ms",
                            // Этап 8E: ограниченный параллелизм (backpressure)
                            "--app.mq.consumer.kafka.concurrency=2",
                            "--app.mq.consumer.kafka.max-poll-records=50",
                            "--logging.level.root=WARN");

            metrics = app.getBean(ConsumerMetrics.class);
            simulator = app.getBean(PaymentSimulator.class);
            listenerRegistry = app.getBean(KafkaListenerEndpointRegistry.class);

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
            simulator.clearGatewayDown();
            simulator.clearSlowDown();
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
     * 8E.1) Медленный consumer: большой поток заказов, шлюз медленный.
     *
     * <p>Ожидаем: (a) lag реально растёт (backlog копируется в Kafka —
     * сообщения НЕ теряются, а ждут); (b) все LOAD_SIZE платежей
     * COMPLETED (ни одно событие не потеряно); (c) в конце lag сходится
     * к 0 (consumer догнал поток).
     */
    @Test
    void slowConsumer_backlogBuildsAndDrains_noMessageLoss() throws Exception {
        UUID loadPrefix = UUID.randomUUID();
        List<UUID> orderIds = new java.util.ArrayList<>();
        for (int i = 0; i < LOAD_SIZE; i++) {
            orderIds.add(UUID.randomUUID());
        }

        simulator.slowDown(GATEWAY_DELAY_MS);
        try {
            long maxLagSeen = 0;
            // публикуем весь поток, параллельно наблюдая рост lag
            for (UUID orderId : orderIds) {
                OrderCreatedEvent event = OrderCreatedEvent.forOrder(
                        orderId, "cust-8e-load", new BigDecimal("100.00"),
                        "product-load", 1, "corr-8e-" + loadPrefix);
                produce(KafkaConstants.ORDERS_EVENTS_TOPIC, orderId.toString(),
                        KafkaConstants.EVENT_ORDER_CREATED, MAPPER.writeValueAsString(event));
            }
            // ждём, пока все LOAD_SIZE платежей станут COMPLETED;
            // заодно фиксируем максимум lag, который видели по пути
            long deadline = System.currentTimeMillis() + 120_000;
            while (System.currentTimeMillis() < deadline
                    && ourCompletedCount(orderIds) < LOAD_SIZE) {
                maxLagSeen = Math.max(maxLagSeen, metrics.totalLag());
                Thread.sleep(200);
            }
            maxLagSeen = Math.max(maxLagSeen, metrics.totalLag());

            // (a) backlog действительно копился — lag был > 0
            assertThat(maxLagSeen)
                    .as("lag рос при медленном consumer (backlog копился в Kafka)")
                    .isGreaterThanOrEqualTo(1);

            // (b) ни одно сообщение не потеряно
            assertThat(ourCompletedCount(orderIds))
                    .as("все заказы обработаны, ничего не потеряно")
                    .isEqualTo(LOAD_SIZE);

            // (c) consumer догнал поток — lag вернулся к 0
            await().atMost(20, TimeUnit.SECONDS).pollInterval(300, TimeUnit.MILLISECONDS)
                    .until(() -> metrics.totalLag() == 0);
        } finally {
            simulator.clearSlowDown();
        }
    }

    /**
     * 8E.2) Остановка consumer'а: сообщения НЕ теряются — копятся (lag
     * растёт), после восстановления consumer их обрабатывает (redelivery,
     * at-least-once). Дублей при повторной доставке нет (тест 8E.3).
     */
    @Test
    void consumerStopped_noLoss_recoversAfterRestart() throws Exception {
        List<UUID> orderIds = List.of(UUID.randomUUID(), UUID.randomUUID(),
                UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID());

        // останавливаем consumer (аналог упавшего процесса/ребаланса)
        MessageListenerContainer container = containerFor(KafkaConstants.PAYMENTS_CONSUMER_GROUP);
        container.stop();

        try {
            // публикуем, пока consumer мёртв
            for (UUID orderId : orderIds) {
                OrderCreatedEvent event = OrderCreatedEvent.forOrder(
                        orderId, "cust-8e-stop", new BigDecimal("100.00"),
                        "product-stop", 1, "corr-8e-stop");
                produce(KafkaConstants.ORDERS_EVENTS_TOPIC, orderId.toString(),
                        KafkaConstants.EVENT_ORDER_CREATED, MAPPER.writeValueAsString(event));
            }

            // consumer мёртв — сообщения ждут в Kafka: lag растёт
            await().atMost(20, TimeUnit.SECONDS).pollInterval(300, TimeUnit.MILLISECONDS)
                    .until(() -> metrics.totalLag() >= orderIds.size());

            // ничего ещё не обработано
            Thread.sleep(1500);
            assertThat(ourCompletedCount(orderIds))
                    .as("consumer остановлен — ничего не обработано")
                    .isZero();

            // восстанавливаем consumer
            container.start();

            // все накопленные сообщения доставлены и обработаны (без потерь)
            await().atMost(60, TimeUnit.SECONDS).pollInterval(300, TimeUnit.MILLISECONDS)
                    .until(() -> ourCompletedCount(orderIds) >= orderIds.size());
            assertThat(ourCompletedCount(orderIds)).isEqualTo(orderIds.size());

            // lag снова 0
            await().atMost(20, TimeUnit.SECONDS).pollInterval(300, TimeUnit.MILLISECONDS)
                    .until(() -> metrics.totalLag() == 0);
        } finally {
            // на всякий случай consumer работает дальше
            if (!container.isRunning()) {
                container.start();
            }
        }
    }

    /**
     * 8E.3) Повторная доставка одного и того же события (красный флажок
     * at-least-once): ровно один платёж, один маркер eventId, ровно один
     * PaymentCompleted. Идемпотентность по eventId (этап 6) гасит дубли.
     */
    @Test
    void redeliveredEvent_processedOnce_noDuplicates() throws Exception {
        UUID orderId = UUID.randomUUID();
        OrderCreatedEvent event = OrderCreatedEvent.forOrder(
                orderId, "cust-8e-redelivery", new BigDecimal("100.00"),
                "product-redel", 1, "corr-8e-redelivery");
        String json = MAPPER.writeValueAsString(event);

        // одно и то же событие — три доставки (как после rebalance/stop)
        produce(KafkaConstants.ORDERS_EVENTS_TOPIC, orderId.toString(),
                KafkaConstants.EVENT_ORDER_CREATED, json);
        produce(KafkaConstants.ORDERS_EVENTS_TOPIC, orderId.toString(),
                KafkaConstants.EVENT_ORDER_CREATED, json);
        produce(KafkaConstants.ORDERS_EVENTS_TOPIC, orderId.toString(),
                KafkaConstants.EVENT_ORDER_CREATED, json);

        await().atMost(40, TimeUnit.SECONDS).pollInterval(300, TimeUnit.MILLISECONDS)
                .until(() -> "COMPLETED".equals(jdbcValueIn("paymentdb",
                        "SELECT status FROM payments WHERE order_id = ?", orderId.toString())));

        assertThat(countRowsIn("paymentdb",
                "SELECT count(*) FROM payments WHERE order_id = ?", orderId.toString()))
                .as("ровно один платёж (дубли доставки не создали вторых)").isEqualTo(1);
        assertThat(countRowsIn("paymentdb",
                "SELECT count(*) FROM processed_order_events WHERE event_id = ?",
                event.eventId().toString()))
                .as("ровно один маркер eventId").isEqualTo(1);

        await().atMost(40, TimeUnit.SECONDS).pollInterval(300, TimeUnit.MILLISECONDS)
                .until(() -> countTopicRecords(KafkaConstants.PAYMENTS_EVENTS_TOPIC,
                        orderId.toString(), KafkaConstants.EVENT_PAYMENT_COMPLETED) >= 1);
        Thread.sleep(3000); // стабилизация: дубли (если бы были) уже опубликованы
        assertThat(countTopicRecords(KafkaConstants.PAYMENTS_EVENTS_TOPIC,
                orderId.toString(), KafkaConstants.EVENT_PAYMENT_COMPLETED))
                .as("ровно один PaymentCompleted").isEqualTo(1);
        assertThat(countTopicRecords(KafkaConstants.ORDERS_EVENTS_DLT,
                orderId.toString(), null)).as("в DLT ничего не упало").isZero();
    }

    /**
     * 8E.4) Сбой шлюза: bounded retry исчерпан — события в DLT, и это
     * видно в метриках: mq.consumer.errors растёт, mq.consumer.error.rate
     * (скользящее окно) > 0. Ограниченный retry — messages не «зависают»
     * в бесконечных повторах (см. README «почему бесконечный retry опасен»).
     */
    @Test
    void gatewayDown_errorsGoToDlt_errorRateMetricRises() throws Exception {
        List<UUID> orderIds = List.of(UUID.randomUUID(), UUID.randomUUID(),
                UUID.randomUUID(), UUID.randomUUID());

        simulator.gatewayDown();
        try {
            for (UUID orderId : orderIds) {
                OrderCreatedEvent event = OrderCreatedEvent.forOrder(
                        orderId, "cust-8e-fail", new BigDecimal("100.00"),
                        "product-fail", 1, "corr-8e-fail");
                produce(KafkaConstants.ORDERS_EVENTS_TOPIC, orderId.toString(),
                        KafkaConstants.EVENT_ORDER_CREATED, MAPPER.writeValueAsString(event));
            }

            // все события после bounded retry (2 retry) ушли в DLT
            int[] dltTotal = {0};
            await().atMost(60, TimeUnit.SECONDS).pollInterval(500, TimeUnit.MILLISECONDS)
                    .until(() -> {
                        int sum = 0;
                        for (UUID id : orderIds) {
                            sum += countTopicRecords(KafkaConstants.ORDERS_EVENTS_DLT,
                                    id.toString(), null);
                        }
                        dltTotal[0] = sum;
                        return sum >= orderIds.size();
                    });
            assertThat(dltTotal[0]).as("каждое событие после исчерпания retry в DLT")
                    .isEqualTo(orderIds.size());

            // метрики отражают ошибки: total и rate (скользящее окно)
            assertThat(metrics.totalErrors())
                    .as("mq.consumer.errors считает ошибки обработки")
                    .isGreaterThanOrEqualTo(orderIds.size());
            assertThat(metrics.errorRatePerMinute())
                    .as("mq.consumer.error.rate (gauge) отражает текущий поток ошибок")
                    .isGreaterThan(0);

            // ни одного платежа не создано (все откатились до шлюза)
            assertThat(ourCompletedCount(orderIds)).isZero();
        } finally {
            simulator.clearGatewayDown();
        }
    }

    // ============================ ХЕЛПЕРЫ ============================

    /**
     * Container listener'а для consumer group payments-group (в Kafka-режиме
     * payment-service слушает только orders.events) — чтобы остановить/
     * запустить consumer в тестах.
     */
    private static MessageListenerContainer containerFor(String group) {
        return listenerRegistry.getListenerContainers().stream()
                .filter(c -> group.equals(c.getGroupId()))
                .findFirst()
                .orElseThrow(() -> new AssertionError(
                        "listener container for group " + group + " not found"));
    }

    /** Сколько из наших заказов уже COMPLETED (JDBC, точный подсчёт). */
    private static int ourCompletedCount(List<UUID> orderIds) {
        StringBuilder in = new StringBuilder();
        for (int i = 0; i < orderIds.size(); i++) {
            if (i > 0) {
                in.append(", ");
            }
            in.append("?");
        }
        try (Connection c = DriverManager.getConnection(jdbcUrl("paymentdb"),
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

    /** Публикация записи с заголовком x-event-type (как делает order-service). */
    private static void produce(String topic, String key, String type, String value)
            throws Exception {
        ProducerRecord<String, String> rec = new ProducerRecord<>(topic, key, value);
        rec.headers().add(KafkaConstants.EVENT_TYPE_HEADER,
                type.getBytes(StandardCharsets.UTF_8));
        producer.send(rec).get(10, TimeUnit.SECONDS);
    }

    /**
     * Количество записей в топике с ключом key (и, опционально, типом из
     * заголовка x-event-type). Читаем «голым» consumer'ом с начала.
     */
    private static int countTopicRecords(String topic, String key, String type) {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "it-8e-count-" + UUID.randomUUID());
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(topic));
            int count = 0;
            int emptyPolls = 0;
            long deadline = System.currentTimeMillis() + 20_000;
            while (System.currentTimeMillis() < deadline && emptyPolls < 3) {
                ConsumerRecords<String, String> recs = consumer.poll(Duration.ofMillis(500));
                if (recs.isEmpty()) {
                    emptyPolls++;
                    continue;
                }
                emptyPolls = 0;
                for (ConsumerRecord<String, String> r : recs) {
                    if (!key.equals(r.key())) {
                        continue;
                    }
                    if (type != null && !type.equals(header(r, KafkaConstants.EVENT_TYPE_HEADER))) {
                        continue;
                    }
                    count++;
                }
            }
            return count;
        }
    }

    private static String header(ConsumerRecord<String, String> record, String name) {
        org.apache.kafka.common.header.Header h = record.headers().lastHeader(name);
        return h == null ? "" : new String(h.value(), StandardCharsets.UTF_8);
    }

    private static Integer countRowsIn(String db, String sql, String uuidArg) {
        Object v = jdbcValueIn(db, sql, uuidArg);
        return v == null ? null : ((Number) v).intValue();
    }

    private static Object jdbcValueIn(String db, String sql, String uuidArg) {
        try (Connection c = DriverManager.getConnection(jdbcUrl(db),
                PG.getUsername(), PG.getPassword());
             PreparedStatement ps = c.prepareStatement(sql)) {
            ps.setObject(1, UUID.fromString(uuidArg));
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getObject(1) : null;
            }
        } catch (Exception e) {
            throw new AssertionError("Cannot query " + db, e);
        }
    }

    private static String jdbcUrl(String db) {
        return PG.getJdbcUrl().replace("/postgres", "/" + db);
    }
}
