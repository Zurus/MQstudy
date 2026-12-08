package com.example.mq.order.api;

import com.example.mq.common.KafkaConstants;
import com.example.mq.inventory.InventoryApplication;
import com.example.mq.payment.PaymentApplication;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIf;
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
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.containers.PostgreSQLContainer;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * E2E-тест этапа 8 (saga, choreography на Kafka): order-service +
 * payment-service + inventory-service в одной JVM, реальные PostgreSQL
 * (3 БД) и Apache Kafka (Testcontainers):
 *
 * <pre>
 * HAPPY PATH (успешный сценарий):
 *   POST /api/orders
 *   -> order CREATED
 *   -> OrderCreated (orders.events, key=orderId)
 *   -> payment-service: платёж COMPLETED -> PaymentCompleted (payments.events)
 *   -> order-service: PAID
 *   -> inventory-service (PaymentCompleted): резерв RESERVED (inventory_items)
 *      -> InventoryReserved (inventory.events)
 *   -> order-service: CONFIRMED
 *
 * КОМПЕНСАЦИЯ (товара нет):
 *   ... до PaymentCompleted/PAID то же самое
 *   -> inventory-service: FAILED (недостаточно/нет товара)
 *      -> InventoryFailed (inventory.events)
 *   -> order-service: CANCELLING -> OrderCancelled (outbox -> orders.events)
 *   -> payment-service: REFUNDED -> PaymentRefunded (payments.events)
 *   -> order-service: CANCELLED
 * </pre>
 *
 * Без Docker-демона тесты класса пропускаются автоматически
 * (DockerCondition — тот же паттерн, что в {@link KafkaIntegrationTest}).
 *
 * <p>Тесты 4–5 (этап 8B) проверяют идемпотентность на реальном потоке:
 * повторная публикация той же записи (duplicate event) и событие с новым
 * eventId на тот же заказ (duplicate business operation) не создают
 * побочных эффектов: ни второго OrderPaid, ни второй компенсации.
 */
@EnabledIf("com.example.mq.order.test.DockerCondition#isDockerAvailable")
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class SagaIntegrationTest {

    static final PostgreSQLContainer<?> PG = new PostgreSQLContainer<>("postgres:16-alpine")
            .withDatabaseName("orderdb")
            .withInitScript("test-postgres-init.sql"); // создаст и paymentdb + inventorydb

    static final KafkaContainer KAFKA = new KafkaContainer(
            org.testcontainers.utility.DockerImageName.parse("apache/kafka:3.7.0"));

    static ConfigurableApplicationContext paymentApp;
    static ConfigurableApplicationContext inventoryApp;
    static String inventoryBaseUrl;
    static Producer<String, String> producer;

    static {
        if (DockerClientFactory.instance().isDockerAvailable()) {
            PG.start();
            KAFKA.start();

            Map<String, Object> producerProps = new HashMap<>();
            producerProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
            producerProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
            producerProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
            producerProps.put(ProducerConfig.ACKS_CONFIG, "all");
            producer = new KafkaProducer<>(producerProps);

            paymentApp = new SpringApplicationBuilder(PaymentApplication.class)
                    .web(WebApplicationType.SERVLET)
                    .run(kafkaArgs(
                            "--server.port=0",
                            "--spring.datasource.url=" + jdbcUrl("paymentdb"),
                            "--spring.datasource.username=" + PG.getUsername(),
                            "--spring.datasource.password=" + PG.getPassword(),
                            // быстрый retry (не влияет на сценарий, но ускоряет DLT-ветки)
                            "--app.mq.retry.backoff-base=200ms",
                            "--app.mq.retry.max-retries=2",
                            "--logging.level.root=WARN"));

            inventoryApp = new SpringApplicationBuilder(InventoryApplication.class)
                    .web(WebApplicationType.SERVLET)
                    .run(kafkaArgs(
                            "--server.port=0",
                            "--spring.datasource.url=" + jdbcUrl("inventorydb"),
                            "--spring.datasource.username=" + PG.getUsername(),
                            "--spring.datasource.password=" + PG.getPassword(),
                            "--spring.flyway.locations=classpath:db/migration/inventory",
                            "--app.mq.retry.backoff-base=200ms",
                            "--app.mq.retry.max-retries=2",
                            "--logging.level.root=WARN"));

            inventoryBaseUrl = "http://localhost:"
                    + inventoryApp.getEnvironment().getProperty("local.server.port", Integer.class);
        }
    }

    private static String[] kafkaArgs(String... extra) {
        List<String> all = new ArrayList<>(List.of(
                "--app.rabbitmq.enabled=false",
                "--app.kafka.enabled=true",
                "--spring.kafka.bootstrap-servers=" + KAFKA.getBootstrapServers()));
        all.addAll(List.of(extra));
        return all.toArray(new String[0]);
    }

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", PG::getJdbcUrl);
        registry.add("spring.datasource.username", PG::getUsername);
        registry.add("spring.datasource.password", PG::getPassword);
        // order-service в Kafka-режиме (тот же брокер, что и соседние сервисы)
        registry.add("app.rabbitmq.enabled", () -> "false");
        registry.add("app.kafka.enabled", () -> "true");
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
    }

    /** jdbc-url к нужной БД на общем Testcontainers-PostgreSQL. */
    private static String jdbcUrl(String db) {
        return "jdbc:postgresql://" + PG.getHost() + ":" + PG.getMappedPort(5432) + "/" + db;
    }

    @Autowired
    private TestRestTemplate rest;

    // ============================ ТЕСТЫ ============================

    /**
     * 1) Успешный сценарий saga: весь путь до CONFIRMED.
     *    Платёж COMPLETED, резерв RESERVED, товар реально списан
     *    из inventory_items (available -N, reserved +N).
     */
    @Test
    void sagaHappyPath_orderBecomesConfirmed_paymentCompleted_stockReserved() throws Exception {
        int quantity = 2;
        String orderId = createOrder("saga-ok", "100.00", "product-1", quantity);

        // saga завершена: заказ CONFIRMED (оплата + резерв товара)
        await().atMost(30, TimeUnit.SECONDS).pollInterval(300, TimeUnit.MILLISECONDS)
                .until(() -> "CONFIRMED".equals(orderStatus(orderId)));

        assertThat(paymentStatus(orderId)).isEqualTo("COMPLETED");
        assertThat(reservationStatus(orderId)).isEqualTo("RESERVED");

        // товар списан: available 100-(quantity) из начальных 100, reserved +quantity
        Object[] stock = inventoryStock("product-1");
        assertThat((Long) stock[0]).isEqualTo(100L - quantity);
        assertThat((Long) stock[1]).isEqualTo((long) quantity);
    }

    /**
     * 2) Компенсация: inventory-service не смог зарезервировать товар
     *    (симулятор «нет товара») -> InventoryFailed -> order-service
     *    запускает компенсацию -> payment-service возвращает платёж
     *    (REFUNDED + PaymentRefunded) -> заказ CANCELLED.
     */
    @Test
    void sagaInventoryFailure_compensationRefundsPaymentAndCancelsOrder() {
        TestRestTemplate inventoryRest = new TestRestTemplate();
        try {
            // «склад» отказывает всем (ветка InventoryFailed)
            assertThat(inventoryRest.exchange(inventoryBaseUrl + "/internal/simulator/out-of-stock",
                    HttpMethod.POST, null, Void.class).getStatusCode().value()).isEqualTo(204);

            String orderId = createOrder("saga-fail", "300.00", "product-1", 1);

            // компенсация завершена: заказ CANCELLED, деньги возвращены
            await().atMost(40, TimeUnit.SECONDS).pollInterval(300, TimeUnit.MILLISECONDS)
                    .until(() -> "CANCELLED".equals(orderStatus(orderId)));

            assertThat(paymentStatus(orderId)).isEqualTo("REFUNDED");
            assertThat(reservationStatus(orderId)).isEqualTo("FAILED");
        } finally {
            inventoryRest.exchange(inventoryBaseUrl + "/internal/simulator/out-of-stock",
                    HttpMethod.DELETE, null, Void.class);
        }
    }

    /**
     * 3) Saga-события одного заказа идут в ОДНУ партицию (key = orderId):
     *    порядок событий одного заказа сохраняется (OrderCreated,
     *    PaymentCompleted, InventoryReserved/Failed — FIFO внутри партиции).
     */
    @Test
    void sagaEventsOfOneOrder_shareSamePartition() throws Exception {
        String orderId = createOrder("saga-partition", "50.00", "product-2", 1);

        await().atMost(30, TimeUnit.SECONDS).pollInterval(300, TimeUnit.MILLISECONDS)
                .until(() -> "CONFIRMED".equals(orderStatus(orderId)));

        int ordersPartition = partitionOfLastRecordForKey(KafkaConstants.ORDERS_EVENTS_TOPIC, orderId);
        int paymentsPartition = partitionOfLastRecordForKey(KafkaConstants.PAYMENTS_EVENTS_TOPIC, orderId);
        int inventoryPartition = partitionOfLastRecordForKey(KafkaConstants.INVENTORY_EVENTS_TOPIC, orderId);
        assertThat(ordersPartition).isEqualTo(paymentsPartition)
                .as("все события одного orderId должны быть в одной партиции (порядок saga)");
        assertThat(paymentsPartition).isEqualTo(inventoryPartition);
    }

    /**
     * 4) Этап 8B: повторные события не создают побочных эффектов.
     *    a) «duplicate event»: та же запись PaymentCompleted (тот же eventId)
     *       опубликована повторно — consumer по маркеру eventId просто
     *       пропускает её: ни второго OrderPaid, ни смены статуса;
     *    b) «duplicate business operation»: PaymentCompleted с НОВЫМ eventId
     *       на тот же заказ — бизнес-защита (статус уже CONFIRMED, а не
     *       CREATED) гасит её: ни второго OrderPaid, ни второй оплаты.
     */
    @Test
    void sagaHappyPath_replayedAndBusinessDuplicatePaymentCompleted_noSideEffects() throws Exception {
        String orderId = createOrder("saga-dup", "120.00", "product-1", 1);
        await().atMost(30, TimeUnit.SECONDS).pollInterval(300, TimeUnit.MILLISECONDS)
                .until(() -> "CONFIRMED".equals(orderStatus(orderId)));

        // a) повтор ТОВАЖЕ ЗАПИСИ (тот же eventId) — дубликат доставки
        ConsumerRecord<String, String> original =
                fetchRecordByType(KafkaConstants.PAYMENTS_EVENTS_TOPIC,
                        orderId, KafkaConstants.EVENT_PAYMENT_COMPLETED);
        assertThat(original).as("оригинальная запись PaymentCompleted найдена").isNotNull();
        republish(original);
        Thread.sleep(4000); // consumer должен успеть обработать дубликат как no-op

        // b) дублирующая БИЗНЕС-операция: новый eventId, тот же заказ/платёж
        //    (paymentId берём из JSON оригинальной записи честным парсингом)
        var node = MAPPER.readTree(original.value());
        com.example.mq.common.PaymentCompletedEvent businessDuplicate =
                com.example.mq.common.PaymentCompletedEvent.forPayment(
                        UUID.fromString(node.get("paymentId").asText()),
                        UUID.fromString(orderId),
                        new BigDecimal("120.00"), "product-1", 1, "saga-dup-biz");
        produceRaw(KafkaConstants.PAYMENTS_EVENTS_TOPIC, orderId,
                KafkaConstants.EVENT_PAYMENT_COMPLETED, MAPPER.writeValueAsString(businessDuplicate));
        // ждём, пока бизнес-дубликат будет обработан (маркер нового eventId закоммитится)
        await().atMost(20, TimeUnit.SECONDS).pollInterval(300, TimeUnit.MILLISECONDS)
                .until(() -> ((Number) jdbcOneIn("orderdb",
                        "SELECT count(*) FROM processed_payment_events WHERE order_id = ?", orderId))
                        .intValue() >= 2);
        Thread.sleep(2000);

        // статус не изменился; OrderPaid за весь сценарий — ровно ОДИН
        assertThat(orderStatus(orderId)).isEqualTo("CONFIRMED");
        assertThat(countTopicRecords(KafkaConstants.ORDERS_EVENTS_TOPIC,
                orderId, KafkaConstants.EVENT_ORDER_PAID))
                .as("ровно один OrderPaid: ни повторная доставка, ни бизнес-дубликат "
                        + "вторую оплату не создали").isEqualTo(1);
        assertThat(paymentStatus(orderId)).isEqualTo("COMPLETED");
    }

    /**
     * 5) Этап 8B: повторный PaymentRefunded не запускает вторую компенсацию
     *    и не меняет состояние. После сценария с компенсацией (товара нет)
     *    та же запись PaymentRefunded (тот же eventId) публикуется повторно:
     *    маркер eventId -> no-op. Заказ остаётся CANCELLED, OrderCancelled
     *    за весь сценарий — ровно один (первый, из компенсации), платёж
     *    остаётся REFUNDED (деньги возвращены один раз).
     */
    @Test
    void sagaCompensation_replayedPaymentRefunded_noSecondCompensation() throws Exception {
        TestRestTemplate inventoryRest = new TestRestTemplate();
        try {
            assertThat(inventoryRest.exchange(inventoryBaseUrl + "/internal/simulator/out-of-stock",
                    HttpMethod.POST, null, Void.class).getStatusCode().value()).isEqualTo(204);

            String orderId = createOrder("saga-dup-refund", "300.00", "product-1", 1);
            await().atMost(40, TimeUnit.SECONDS).pollInterval(300, TimeUnit.MILLISECONDS)
                    .until(() -> "CANCELLED".equals(orderStatus(orderId)));

            // повтор той же записи PaymentRefunded (тот же eventId)
            ConsumerRecord<String, String> refunded =
                    fetchRecordByType(KafkaConstants.PAYMENTS_EVENTS_TOPIC,
                            orderId, KafkaConstants.EVENT_PAYMENT_REFUNDED);
            assertThat(refunded).as("оригинальная запись PaymentRefunded найдена").isNotNull();
            republish(refunded);
            Thread.sleep(4000); // consumer должен успеть обработать дубликат как no-op

            // состояние неизменно: вторая компенсация не запустилась
            assertThat(orderStatus(orderId)).isEqualTo("CANCELLED");
            assertThat(paymentStatus(orderId)).isEqualTo("REFUNDED");
            assertThat(countTopicRecords(KafkaConstants.ORDERS_EVENTS_TOPIC,
                    orderId, KafkaConstants.EVENT_ORDER_CANCELLED))
                    .as("ровно один OrderCancelled (первый, из компенсации)").isEqualTo(1);
        } finally {
            inventoryRest.exchange(inventoryBaseUrl + "/internal/simulator/out-of-stock",
                    HttpMethod.DELETE, null, Void.class);
        }
    }

    /**
     * 6) Этап 10: метрики saga-компенсаций (mq.saga.compensations).
     * После InventoryFailed для оплаченного заказа
     * {phase=initiated, reason} +1; после PaymentRefunded
     * {phase=completed, ТОТ ЖЕ reason} +1 (reason подтягивается из маркера
     * processed_saga_events.reason). «Висящие» компенсации
     * (initiated − completed) по завершении сценария = 0.
     */
    @Test
    void sagaCompensation_metrics_initiatedAndCompletedShareReason() {
        TestRestTemplate inventoryRest = new TestRestTemplate();
        final String reason = "out of stock (simulator)";
        try {
            double initiatedBefore = metricSagaCompensations("initiated", reason);
            double completedBefore = metricSagaCompensations("completed", reason);

            inventoryRest.exchange(inventoryBaseUrl + "/internal/simulator/out-of-stock",
                    HttpMethod.POST, null, Void.class);

            String orderId = createOrder("saga-10-metrics", "200.00", "product-1", 1);
            await().atMost(40, TimeUnit.SECONDS).pollInterval(300, TimeUnit.MILLISECONDS)
                    .until(() -> "CANCELLED".equals(orderStatus(orderId)));

            // initiated: компенсация запущена (OrderCancelled опубликован)
            double initiated = metricSagaCompensations("initiated", reason);
            assertThat(initiated - initiatedBefore)
                    .as("mq.saga.compensations{phase=initiated, reason=%s}", reason)
                    .isEqualTo(1.0);
            // completed: причина та же — «висящих» компенсаций нет
            double completed = metricSagaCompensations("completed", reason);
            assertThat(completed - completedBefore)
                    .as("mq.saga.compensations{phase=completed, reason=%s}", reason)
                    .isEqualTo(1.0);
        } finally {
            inventoryRest.exchange(inventoryBaseUrl + "/internal/simulator/out-of-stock",
                    HttpMethod.DELETE, null, Void.class);
        }
    }

    /**
     * Сумма counter'а mq.saga.compensations{service=order-service,
     * phase=..., reason=...} через actuator order-service (COUNT-статистика).
     */
    @SuppressWarnings("unchecked")
    private double metricSagaCompensations(String phase, String reason) {
        String url = "/actuator/metrics/mq.saga.compensations"
                + "?tag=phase=" + phase
                + "&tag=reason=" + java.net.URLEncoder.encode(reason, java.nio.charset.StandardCharsets.UTF_8);
        ResponseEntity<Map> resp = rest.getForEntity(url, Map.class);
        assertThat(resp.getStatusCode().value()).isEqualTo(200);
        List<Map<String, Object>> measurements =
                (List<Map<String, Object>>) resp.getBody().get("measurements");
        return measurements == null ? 0.0 : measurements.stream()
                .filter(m -> "COUNT".equals(m.get("statistic")))
                .mapToDouble(m -> ((Number) m.get("value")).doubleValue())
                .sum();
    }

    // ============================ ХЕЛПЕРЫ ============================

    /**
     * Этап 8B: тот же mapper, что у сервисов (JavaTimeModule, Instant — ISO
     * строка): тестовые записи сериализуются/парсятся идентично производным.
     */
    static final com.fasterxml.jackson.databind.ObjectMapper MAPPER =
            new com.fasterxml.jackson.databind.ObjectMapper().findAndRegisterModules()
                    .disable(com.fasterxml.jackson.databind.SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);

    /** Публикация «сырой» записи с заголовком x-event-type (как сервисы). */
    private static void produceRaw(String topic, String key, String type, String value) {
        try {
            ProducerRecord<String, String> rec = new ProducerRecord<>(topic, key, value);
            rec.headers().add(KafkaConstants.EVENT_TYPE_HEADER,
                    type.getBytes(StandardCharsets.UTF_8));
            producer.send(rec).get(10, TimeUnit.SECONDS);
        } catch (Exception e) {
            throw new AssertionError("Cannot produce to " + topic, e);
        }
    }

    /** Повторная публикация ТОЙ ЖЕ ЗАПИСИ (тот же eventId, те же заголовки). */
    private static void republish(ConsumerRecord<String, String> record) {
        try {
            ProducerRecord<String, String> rec = new ProducerRecord<>(
                    record.topic(), record.key(), record.value());
            record.headers().forEach(h -> rec.headers().add(h.key(), h.value()));
            producer.send(rec).get(10, TimeUnit.SECONDS);
        } catch (Exception e) {
            throw new AssertionError("Cannot republish record from " + record.topic(), e);
        }
    }

    /**
     * Первая запись в топике с ключом key и типом из заголовка x-event-type
     * (читаем с начала «голым» consumer'ом).
     */
    private static ConsumerRecord<String, String> fetchRecordByType(String topic,
                                                                    String key, String type) {
        try {
            for (ConsumerRecord<String, String> r : scanTopic(topic)) {
                if (key.equals(r.key()) && type.equals(header(r, KafkaConstants.EVENT_TYPE_HEADER))) {
                    return r;
                }
            }
            return null;
        } catch (Exception e) {
            throw new AssertionError("Cannot scan topic " + topic, e);
        }
    }

    /** Количество записей в топике с ключом key и (опц.) типом x-event-type. */
    private static int countTopicRecords(String topic, String key, String type) {
        int count = 0;
        try {
            for (ConsumerRecord<String, String> r : scanTopic(topic)) {
                if (key.equals(r.key())
                        && (type == null || type.equals(header(r, KafkaConstants.EVENT_TYPE_HEADER)))) {
                    count++;
                }
            }
        } catch (Exception e) {
            throw new AssertionError("Cannot scan topic " + topic, e);
        }
        return count;
    }

    /**
     * Полное чтение (маленького) топика с начала: новая consumer group,
     * poll до трёх пустых подряд (записей больше не прибывает).
     */
    private static List<ConsumerRecord<String, String>> scanTopic(String topic) throws Exception {
        Map<String, Object> props = new HashMap<>();
        props.put(org.apache.kafka.clients.consumer.ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
                KAFKA.getBootstrapServers());
        props.put(org.apache.kafka.clients.consumer.ConsumerConfig.GROUP_ID_CONFIG,
                "it-saga-scan-" + UUID.randomUUID());
        props.put(org.apache.kafka.clients.consumer.ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
                org.apache.kafka.common.serialization.StringDeserializer.class);
        props.put(org.apache.kafka.clients.consumer.ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
                org.apache.kafka.common.serialization.StringDeserializer.class);
        props.put(org.apache.kafka.clients.consumer.ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(org.apache.kafka.clients.consumer.ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        try (org.apache.kafka.clients.consumer.KafkaConsumer<String, String> consumer =
                     new org.apache.kafka.clients.consumer.KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(topic));
            List<ConsumerRecord<String, String>> all = new ArrayList<>();
            int emptyPolls = 0;
            long deadline = System.currentTimeMillis() + 20_000;
            while (System.currentTimeMillis() < deadline && emptyPolls < 3) {
                org.apache.kafka.clients.consumer.ConsumerRecords<String, String> recs =
                        consumer.poll(java.time.Duration.ofMillis(500));
                if (recs.isEmpty()) {
                    emptyPolls++;
                    continue;
                }
                emptyPolls = 0;
                for (ConsumerRecord<String, String> r : recs) {
                    all.add(r);
                }
            }
            return all;
        }
    }

    private static String header(ConsumerRecord<String, String> record, String name) {
        org.apache.kafka.common.header.Header h = record.headers().lastHeader(name);
        return h == null ? "" : new String(h.value(), StandardCharsets.UTF_8);
    }

    /** Создаёт заказ с товаром и количеством (REST order-service, этап 8). */
    private String createOrder(String correlationId, String amount,
                               String productId, int quantity) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        headers.set("X-Correlation-Id", correlationId);
        ResponseEntity<Map> created = rest.exchange(
                "/api/orders", HttpMethod.POST,
                new HttpEntity<>(Map.of("customerId", "saga-cust",
                        "amount", new BigDecimal(amount),
                        "productId", productId,
                        "quantity", quantity),
                        headers),
                Map.class);
        assertThat(created.getStatusCode().value()).isEqualTo(201);
        return created.getBody().get("id").toString();
    }

    private String orderStatus(String orderId) {
        Map body = rest.getForEntity("/api/orders/" + orderId, Map.class).getBody();
        return body == null ? null : String.valueOf(body.get("status"));
    }

    private String paymentStatus(String orderId) {
        return (String) jdbcOneIn("paymentdb",
                "SELECT status FROM payments WHERE order_id = ?", orderId);
    }

    /** Статус резерва через REST inventory-service. */
    private String reservationStatus(String orderId) {
        Map body = new TestRestTemplate().getForEntity(
                inventoryBaseUrl + "/reservations/" + orderId, Map.class).getBody();
        return body == null ? null : String.valueOf(body.get("status"));
    }

    /** [availableQuantity, reservedQuantity] товара на складе. */
    private Object[] inventoryStock(String productId) {
        try (Connection c = DriverManager.getConnection(jdbcUrl("inventorydb"),
                PG.getUsername(), PG.getPassword());
             PreparedStatement ps = c.prepareStatement(
                     "SELECT available_quantity, reserved_quantity FROM inventory_items WHERE product_id = ?")) {
            ps.setString(1, productId);
            try (ResultSet rs = ps.executeQuery()) {
                assertThat(rs.next()).as("товар %s должен существовать", productId).isTrue();
                return new Object[]{rs.getLong(1), rs.getLong(2)};
            }
        } catch (Exception e) {
            throw new AssertionError("Cannot query inventorydb", e);
        }
    }

    private Object jdbcOneIn(String db, String sql, String uuidArg) {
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

    /**
     * Партиция последнего сообщения с ключом orderId в топике
     * (читаем хвост топика «голым» consumer'ом).
     */
    private int partitionOfLastRecordForKey(String topic, String key) throws Exception {
        java.util.Map<String, Object> props = new java.util.HashMap<>();
        props.put(org.apache.kafka.clients.consumer.ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
                KAFKA.getBootstrapServers());
        props.put(org.apache.kafka.clients.consumer.ConsumerConfig.GROUP_ID_CONFIG,
                "it-saga-partition-" + UUID.randomUUID());
        props.put(org.apache.kafka.clients.consumer.ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
                org.apache.kafka.common.serialization.StringDeserializer.class);
        props.put(org.apache.kafka.clients.consumer.ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
                org.apache.kafka.common.serialization.StringDeserializer.class);
        props.put(org.apache.kafka.clients.consumer.ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(org.apache.kafka.clients.consumer.ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        try (org.apache.kafka.clients.consumer.KafkaConsumer<String, String> consumer =
                     new org.apache.kafka.clients.consumer.KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(topic));
            Integer partition = await().atMost(15, TimeUnit.SECONDS)
                    .pollInterval(200, TimeUnit.MILLISECONDS)
                    .until(() -> {
                        for (ConsumerRecord<String, String> r :
                                consumer.poll(java.time.Duration.ofMillis(500))) {
                            if (key.equals(r.key())) {
                                return r.partition();
                            }
                        }
                        return null;
                    }, java.util.Objects::nonNull);
            return partition;
        }
    }

    @AfterAll
    static void shutdown() {
        if (producer != null) {
            producer.close();
        }
        if (paymentApp != null) {
            paymentApp.close();
        }
        if (inventoryApp != null) {
            inventoryApp.close();
        }
        if (KAFKA.isRunning()) {
            KAFKA.stop();
        }
        if (PG.isRunning()) {
            PG.stop();
        }
    }
}
