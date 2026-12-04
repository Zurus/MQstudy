package com.example.mq.payment.api;

import com.example.mq.common.KafkaConstants;
import com.example.mq.common.OrderCancelledEvent;
import com.example.mq.common.OrderCreatedEvent;
import com.example.mq.payment.PaymentApplication;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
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
 * E2E-тест этапа 8B (конкурентная обработка, «конкурентные дубликаты»):
 * ДВА инстанса payment-service с РАЗНЫМИ consumer group'ами читают один и тот
 * же topic {@code orders.events} (реальный Kafka, Testcontainers). Одна и та же
 * Kafka-запись доставляется КАЖДОЙ группе — то есть одинаковые события
 * обрабатываются параллельно в двух инстансах:
 *
 * <ul>
 *   <li>два одинаковых OrderCreated (один eventId) -> ровно ОДИН платёж,
 *       ровно ОДИН PaymentCompleted, ровно ОДИН маркер eventId, DLT пуст;</li>
 *   <li>два одинаковых OrderCancelled (один eventId) -> ровно ОДИН возврат
 *       (REFUNDED), ровно ОДИН PaymentRefunded, DLT пуст.</li>
 * </ul>
 *
 * <p>Идемпотентность (механика этапа 6, расширена в 8B): маркер eventId
 * (processed_order_events, unique event_id) и бизнес-операция — в одной
 * транзакции; unique-ограничение разрешает гонку: проигравший получает
 * unique_violation -> откат -> no-op (без второго платежа/возврата и без
 * дублирующего события).
 *
 * <p>Без Docker-демона тесты класса пропускаются автоматически
 * (тот же паттерн, что в {@link PaymentApiIntegrationTest}).
 */
@EnabledIf("com.example.mq.payment.test.DockerCondition#isDockerAvailable")
class PaymentConcurrencyIntegrationTest {

    static final PostgreSQLContainer<?> PG =
            new PostgreSQLContainer<>("postgres:16-alpine").withDatabaseName("paymentdb");

    static final KafkaContainer KAFKA = new KafkaContainer(
            DockerImageName.parse("apache/kafka:3.7.0"));

    /** Инстанс A — consumer group payments-group. */
    static ConfigurableApplicationContext appA;
    /** Инстанс B — consumer group payments-group-b (параллельные поставки). */
    static ConfigurableApplicationContext appB;

    static Producer<String, String> producer;

    static final ObjectMapper MAPPER = new ObjectMapper()
            .findAndRegisterModules()
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);

    static {
        if (DockerClientFactory.instance().isDockerAvailable()) {
            PG.start();
            KAFKA.start();

            // Два инстанса payment-service: разные consumer group => каждая
            // группа получает КАЖДОЕ сообщение orders.events => один и тот же
            // eventId обрабатывается параллельно в двух инстансах.
            appA = runInstance(KafkaConstants.PAYMENTS_CONSUMER_GROUP);
            appB = runInstance(KafkaConstants.PAYMENTS_CONSUMER_GROUP + "-b");

            Map<String, Object> props = new HashMap<>();
            props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
            props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
            props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
            props.put(ProducerConfig.ACKS_CONFIG, "all");
            producer = new KafkaProducer<>(props);
        }
    }

    private static ConfigurableApplicationContext runInstance(String consumerGroup) {
        return new SpringApplicationBuilder(PaymentApplication.class)
                .web(WebApplicationType.SERVLET)
                .run(
                        "--server.port=0",
                        "--app.rabbitmq.enabled=false",
                        "--app.kafka.enabled=true",
                        "--spring.kafka.bootstrap-servers=" + KAFKA.getBootstrapServers(),
                        "--app.kafka.payments-consumer-group=" + consumerGroup,
                        "--spring.datasource.url=" + PG.getJdbcUrl().replace("/postgres", "/paymentdb"),
                        "--spring.datasource.username=" + PG.getUsername(),
                        "--spring.datasource.password=" + PG.getPassword(),
                        // быстрый bounded retry: DLT-ветки (если вдруг) не замедляют тест
                        "--app.mq.retry.backoff-base=100ms",
                        "--app.mq.retry.max-retries=2",
                        "--logging.level.root=WARN");
    }

    @AfterAll
    static void shutdown() {
        if (producer != null) {
            producer.close();
        }
        if (appA != null) {
            appA.close();
        }
        if (appB != null) {
            appB.close();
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
     * 8B.1) «Два одинаковых события параллельно»: одна и та же запись
     * OrderCreated (один eventId) опубликована ДВАЖДЫ, и обе записи читают
     * ДВЕ consumer group (два инстанса) => до четырёх параллельных попыток
     * обработки одного и того же события.
     *
     * <p>Результат: ровно ОДИН платёж COMPLETED, ровно ОДИН маркер eventId,
     * ровно ОДИН PaymentCompleted (saga не получает дубль), DLT пуста.
     */
    @Test
    void twoIdenticalOrderCreatedEvents_processedInParallel_exactlyOnePaymentOneEvent() throws Exception {
        UUID orderId = UUID.randomUUID();
        OrderCreatedEvent event = OrderCreatedEvent.forOrder(
                orderId, "cust-8b", new BigDecimal("200.00"), "product-1", 2, "corr-8b-created");
        String json = MAPPER.writeValueAsString(event);

        // одна и та же eventId — ДВЕ записи (duplicated delivery) в topic
        produce(KafkaConstants.ORDERS_EVENTS_TOPIC, orderId.toString(),
                KafkaConstants.EVENT_ORDER_CREATED, json);
        produce(KafkaConstants.ORDERS_EVENTS_TOPIC, orderId.toString(),
                KafkaConstants.EVENT_ORDER_CREATED, json);

        // ровно один платёж по orderId, и он COMPLETED (победитель гонки)
        await().atMost(40, TimeUnit.SECONDS).pollInterval(300, TimeUnit.MILLISECONDS)
                .until(() -> Integer.valueOf(1).equals(countRowsIn("paymentdb",
                        "SELECT count(*) FROM payments WHERE order_id = ?", orderId.toString())));
        assertThat(jdbcValueIn("paymentdb",
                "SELECT status FROM payments WHERE order_id = ?", orderId.toString()))
                .isEqualTo("COMPLETED");

        // ровно один маркер eventId (техническая дедупликация: остальные
        // попытки либо увидели маркер, либо проиграли гонку на unique(event_id))
        assertThat(countRowsIn("paymentdb",
                "SELECT count(*) FROM processed_order_events WHERE event_id = ?",
                event.eventId().toString()))
                .as("ровно один маркер eventId").isEqualTo(1);

        // события для saga: ждём единственный PaymentCompleted, затем
        // гарантируем, что дублей нет (стасиблизация) и DLT пуста
        await().atMost(40, TimeUnit.SECONDS).pollInterval(300, TimeUnit.MILLISECONDS)
                .until(() -> countTopicRecords(KafkaConstants.PAYMENTS_EVENTS_TOPIC,
                        orderId.toString(), KafkaConstants.EVENT_PAYMENT_COMPLETED) >= 1);
        Thread.sleep(3000); // стабилизация: все дубли (если бы были) уже опубликованы
        assertThat(countTopicRecords(KafkaConstants.PAYMENTS_EVENTS_TOPIC,
                orderId.toString(), KafkaConstants.EVENT_PAYMENT_COMPLETED))
                .as("ровно один PaymentCompleted (saga не получает дубль)").isEqualTo(1);
        assertThat(countTopicRecords(KafkaConstants.ORDERS_EVENTS_DLT,
                orderId.toString(), null)).as("в DLT ничего не упало").isZero();
    }

    /**
     * 8B.2) «Ровно одна компенсация»: платёж COMPLETED (обычным путём), затем
     * одна и та же запись OrderCancelled (один eventId) — ДВАЖДЫ, читают ДВЕ
     * consumer group => параллельные попытки одного и того же возврата.
     *
     * <p>Результат: платёж REFUNDED (один), ровно ОДИН маркер eventId
     * отмены, ровно ОДИН PaymentRefunded, DLT пуста. «Повторный
     * PaymentRefunded» денег второй раз не возвращает.
     */
    @Test
    void twoIdenticalOrderCancelledEvents_processedInParallel_exactlyOneRefundOnePaymentRefunded() throws Exception {
        UUID orderId = UUID.randomUUID();

        // шаг 1: обычный платёж (одна запись — гонка не нужна)
        OrderCreatedEvent created = OrderCreatedEvent.forOrder(
                orderId, "cust-8b", new BigDecimal("150.00"), "product-1", 1, "corr-8b-cancel");
        produce(KafkaConstants.ORDERS_EVENTS_TOPIC, orderId.toString(),
                KafkaConstants.EVENT_ORDER_CREATED, MAPPER.writeValueAsString(created));
        await().atMost(40, TimeUnit.SECONDS).pollInterval(300, TimeUnit.MILLISECONDS)
                .until(() -> "COMPLETED".equals(jdbcValueIn("paymentdb",
                        "SELECT status FROM payments WHERE order_id = ?", orderId.toString())));

        // шаг 2: одна и та же отмена (один eventId) — ДВЕ записи, две группы
        OrderCancelledEvent cancelled = OrderCancelledEvent.forOrder(orderId, "corr-8b-cancel");
        String json = MAPPER.writeValueAsString(cancelled);
        produce(KafkaConstants.ORDERS_EVENTS_TOPIC, orderId.toString(),
                KafkaConstants.EVENT_ORDER_CANCELLED, json);
        produce(KafkaConstants.ORDERS_EVENTS_TOPIC, orderId.toString(),
                KafkaConstants.EVENT_ORDER_CANCELLED, json);

        // деньги возвращены ровно один раз: платёж REFUNDED, строка одна
        await().atMost(40, TimeUnit.SECONDS).pollInterval(300, TimeUnit.MILLISECONDS)
                .until(() -> "REFUNDED".equals(jdbcValueIn("paymentdb",
                        "SELECT status FROM payments WHERE order_id = ?", orderId.toString())));
        assertThat(countRowsIn("paymentdb",
                "SELECT count(*) FROM payments WHERE order_id = ?", orderId.toString())).as("одна строка платежа")
                .isEqualTo(1);
        assertThat(countRowsIn("paymentdb",
                "SELECT count(*) FROM processed_order_events WHERE event_id = ?",
                cancelled.eventId().toString()))
                .as("ровно один маркер отмены").isEqualTo(1);

        // ровно один PaymentRefunded (order-service получит компенсацию один раз)
        await().atMost(40, TimeUnit.SECONDS).pollInterval(300, TimeUnit.MILLISECONDS)
                .until(() -> countTopicRecords(KafkaConstants.PAYMENTS_EVENTS_TOPIC,
                        orderId.toString(), KafkaConstants.EVENT_PAYMENT_REFUNDED) >= 1);
        Thread.sleep(3000);
        assertThat(countTopicRecords(KafkaConstants.PAYMENTS_EVENTS_TOPIC,
                orderId.toString(), KafkaConstants.EVENT_PAYMENT_REFUNDED))
                .as("ровно один PaymentRefunded (повторный возврат исключён)").isEqualTo(1);
        assertThat(countTopicRecords(KafkaConstants.ORDERS_EVENTS_DLT,
                orderId.toString(), null)).as("в DLT ничего не упало").isZero();
    }

    // ============================ ХЕЛПЕРЫ ============================

    /** Публикация записи с заголовком x-event-type (как делает order-service). */
    private static void produce(String topic, String key, String type, String value) throws Exception {
        ProducerRecord<String, String> rec = new ProducerRecord<>(topic, key, value);
        rec.headers().add(KafkaConstants.EVENT_TYPE_HEADER,
                type.getBytes(StandardCharsets.UTF_8));
        producer.send(rec).get(10, TimeUnit.SECONDS);
    }

    /**
     * Количество записей в топике с ключом key (и, опционально, типом из
     * заголовка x-event-type). Читаем топик «голым» consumer'ом с начала
     * (новая группа; топик в тесте маленький).
     */
    private static int countTopicRecords(String topic, String key, String type) {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "it-paycon-count-" + UUID.randomUUID());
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
                org.apache.kafka.clients.consumer.ConsumerRecords<String, String> recs =
                        consumer.poll(Duration.ofMillis(500));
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
