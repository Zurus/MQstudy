package com.example.mq.order.api;

import com.example.mq.common.KafkaConstants;
import com.example.mq.common.OrderCreatedEvent;
import com.example.mq.common.PaymentCompletedEvent;
import com.example.mq.common.PaymentStatus;
import com.example.mq.order.service.OrderService;
import com.example.mq.payment.PaymentApplication;
import com.example.mq.payment.domain.Payment;
import com.example.mq.payment.service.PaymentService;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.ProducerRecord;

import java.nio.charset.StandardCharsets;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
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
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.containers.PostgreSQLContainer;

import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Интеграционный тест этапа 6: идемпотентность потребителей
 * (Testcontainers: реальные PostgreSQL (orderdb + paymentdb) и Kafka +
 * реальный payment-service в той же JVM, как в KafkaIntegrationTest).
 *
 * <p>at-least-once доставка (manual ack, коммит offset только после
 * обработки) ГАРАНТИРУЕТ редоставления — задача этапа 6: показать,
 * что редоставление не приводит к побочным эффектам. Маркер eventId
 * и бизнес-операция — в одной транзакции; защита двухуровневая:
 * existsByEventId() (типичный случай) + unique-ограничение (гонка).
 *
 * <p>Сценарии (требования этапа 6):
 * <ol>
 *   <li>один OrderCreated → ровно один Payment (COMPLETED), один маркер,
 *       один PaymentCompleted в payments.events;</li>
 *   <li>три идентичных OrderCreated (redelivery одного события) →
 *       всё ещё один Payment, один маркер, один PaymentCompleted,
 *       ничего в DLT;</li>
 *   <li>один PaymentCompleted → заказ PAID ровно один раз: один
 *       OrderPaid в orders.events, по одному маркеру в обеих БД;</li>
 *   <li>три идентичных PaymentCompleted → побочных эффектов нет:
 *       второго OrderPaid нет, второго маркера нет, второго Payment нет,
 *       DLT пусто;</li>
 *   <li>сбой «между получением события и сохранением маркера» → первая
 *       попытка откатывается, in-memory retry перерабатывает то же событие —
 *       событие НЕ потеряно, DLT пусто;</li>
 *   <li>сбой «между сохранением маркера и бизнес-операцией» → некорректного
 *       состояния нет: платёж и маркер либо оба есть, либо оба отсутствуют
 *       (одна транзакция — откатываются вместе);</li>
 *   <li>конкурентная обработка ДВУХ идентичных OrderCreated (два потока,
 *       реальное PostgreSQL-unique-ограничение) → один Payment, один маркер;</li>
 *   <li>конкурентная обработка ДВУХ идентичных PaymentCompleted → заказ PAID,
 *       один маркер, один OrderPaid.</li>
 * </ol>
 *
 * <p>Конкурентные тесты (7, 8) вызывают сервисы напрямую из двух потоков:
 * unit-мок не может смоделировать блокировку PostgreSQL на unique-индексе
 * (второй INSERT ждёт commit/rollback первой транзакции) — это проверяется
 * только на реальной БД.
 *
 * <p>Без Docker-демона тесты класса пропускаются автоматически.
 */
@EnabledIf("com.example.mq.order.test.DockerCondition#isDockerAvailable")
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class IdempotencyIntegrationTest {

    static final PostgreSQLContainer<?> PG = new PostgreSQLContainer<>("postgres:16-alpine")
            .withDatabaseName("orderdb")
            .withInitScript("test-postgres-init.sql"); // создаст и paymentdb

    static final KafkaContainer KAFKA = new KafkaContainer(
            org.testcontainers.utility.DockerImageName.parse("apache/kafka:3.7.0"));

    static ConfigurableApplicationContext paymentApp;
    static String paymentBaseUrl;

    static {
        if (DockerClientFactory.instance().isDockerAvailable()) {
            PG.start();
            KAFKA.start();

            paymentApp = new SpringApplicationBuilder(PaymentApplication.class)
                    .web(WebApplicationType.SERVLET)
                    .run(kafkaArgs(
                            "--server.port=0",
                            "--spring.datasource.url=" + jdbcUrl("paymentdb"),
                            "--spring.datasource.username=" + PG.getUsername(),
                            "--spring.datasource.password=" + PG.getPassword(),
                            "--spring.flyway.locations=classpath:db/migration/payment",
                            // быстрый in-memory retry: 200ms, 400ms (вместо 1s, 2s, 4s)
                            "--app.mq.retry.backoff-base=200ms",
                            "--app.mq.retry.max-retries=2",
                            "--logging.level.root=WARN"));

            paymentBaseUrl = "http://localhost:"
                    + paymentApp.getEnvironment().getProperty("local.server.port", Integer.class);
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
        registry.add("app.rabbitmq.enabled", () -> "false");
        registry.add("app.kafka.enabled", () -> "true");
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
    }

    private static String jdbcUrl(String db) {
        return "jdbc:postgresql://" + PG.getHost() + ":" + PG.getMappedPort(5432) + "/" + db;
    }

    /** Серилизует события так же, как Spring-приложения (Instant -> ISO-8601). */
    private static final ObjectMapper JSON = JsonMapper.builder()
            .addModule(new JavaTimeModule())
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
            .build();

    @Autowired
    private TestRestTemplate rest;

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    private OrderService orderService;

    @Autowired
    private JdbcTemplate jdbc; // orderdb

    // ============================ ТЕСТЫ ============================

    /**
     * 1) Одно событие OrderCreated обрабатывается ровно один раз:
     *    один Payment (COMPLETED), один маркер eventId, один
     *    PaymentCompleted в payments.events.
     */
    @Test
    void singleOrderCreated_processedExactlyOnce() throws Exception {
        String orderId = UUID.randomUUID().toString();
        String value = JSON.writeValueAsString(newOrderCreated(orderId));

        send(KafkaConstants.ORDERS_EVENTS_TOPIC, orderId, value, KafkaConstants.EVENT_ORDER_CREATED);

        await().atMost(30, TimeUnit.SECONDS).pollInterval(300, TimeUnit.MILLISECONDS)
                .until(() -> "COMPLETED".equals(paymentStatus(orderId)));
        assertThat(paymentCount(orderId)).as("payments в paymentdb").isEqualTo(1);
        assertThat(paymentMarkerCount(orderId)).as("processed_order_events в paymentdb").isEqualTo(1);
        await().atMost(30, TimeUnit.SECONDS).pollInterval(300, TimeUnit.MILLISECONDS)
                .until(() -> countRecords(KafkaConstants.PAYMENTS_EVENTS_TOPIC, orderId) == 1);
    }

    /**
     * 2) Три идентичных OrderCreated (redelivery того же события: тот же
     *    eventId, те же байты) → второй и третий пропускаются по маркеру:
     *    один Payment, один маркер, один PaymentCompleted, DLT пусто.
     */
    @Test
    void threeIdenticalOrderCreated_singlePayment_singleMarker_noDlt() throws Exception {
        String orderId = UUID.randomUUID().toString();
        String value = JSON.writeValueAsString(newOrderCreated(orderId));

        for (int i = 0; i < 3; i++) {
            send(KafkaConstants.ORDERS_EVENTS_TOPIC, orderId, value, KafkaConstants.EVENT_ORDER_CREATED);
        }

        await().atMost(30, TimeUnit.SECONDS).pollInterval(300, TimeUnit.MILLISECONDS)
                .until(() -> "COMPLETED".equals(paymentStatus(orderId)));
        assertThat(paymentCount(orderId)).isEqualTo(1);
        assertThat(paymentMarkerCount(orderId)).isEqualTo(1);
        await().atMost(30, TimeUnit.SECONDS).pollInterval(300, TimeUnit.MILLISECONDS)
                .until(() -> countRecords(KafkaConstants.PAYMENTS_EVENTS_TOPIC, orderId) == 1);
        // все три записи уже прочитаны consumer'ом (ключ orderId, 1 партиция)
        await().atMost(30, TimeUnit.SECONDS).pollInterval(300, TimeUnit.MILLISECONDS)
                .until(() -> countRecords(KafkaConstants.ORDERS_EVENTS_TOPIC, orderId) == 3);
        Thread.sleep(1000); // даём обработать два дубля (пропуск по маркеру)
        assertThat(countRecords(KafkaConstants.ORDERS_EVENTS_DLT, orderId)).isZero();
    }

    /**
     * 3) Одно PaymentCompleted меняет статус заказа ровно один раз:
     *    заказ PAID, один OrderPaid в orders.events, по одному маркеру
     *    в обеих БД, один Payment.
     */
    @Test
    void singlePaymentCompleted_orderPaidExactlyOnce() {
        String orderId = createOrder("idemp-pc-once", "100.00");

        await().atMost(30, TimeUnit.SECONDS).pollInterval(300, TimeUnit.MILLISECONDS)
                .until(() -> "PAID".equals(orderStatus(orderId)));

        assertThat(paymentCount(orderId)).isEqualTo(1);
        assertThat(paymentMarkerCount(orderId)).as("маркер OrderCreated (paymentdb)").isEqualTo(1);
        assertThat(orderMarkerCount(orderId)).as("маркер PaymentCompleted (orderdb)").isEqualTo(1);
        assertThat(countRecords(KafkaConstants.PAYMENTS_EVENTS_TOPIC, orderId)).isEqualTo(1);
        // OrderPaid пишется в outbox вместе со сменой статуса (этап 7) —
        // в топик его относит relay, ждём
        await().atMost(10, TimeUnit.SECONDS).pollInterval(300, TimeUnit.MILLISECONDS)
                .until(() -> countOrderPaid(orderId) == 1);
        assertThat(countOrderPaid(orderId)).as("OrderPaid в orders.events").isEqualTo(1);
    }

    /**
     * 4) Три идентичных PaymentCompleted (дочитываем оригинал из
     *    payments.events и отправляем его повторно 3 раза) → побочных
     *    эффектов нет: всё ещё один OrderPaid, один маркер, один Payment,
     *    заказ PAID, DLT пусто.
     */
    @Test
    void threeIdenticalPaymentCompleted_noSideEffects() throws Exception {
        String orderId = createOrder("idemp-pc-dup", "100.00");
        await().atMost(30, TimeUnit.SECONDS).pollInterval(300, TimeUnit.MILLISECONDS)
                .until(() -> "PAID".equals(orderStatus(orderId)));

        // оригинал PaymentCompleted из topics — те же байты, тот же eventId
        String value = firstRecordValue(KafkaConstants.PAYMENTS_EVENTS_TOPIC, orderId);
        for (int i = 0; i < 3; i++) {
            send(KafkaConstants.PAYMENTS_EVENTS_TOPIC, orderId, value, KafkaConstants.EVENT_PAYMENT_COMPLETED);
        }

        // все четыре записи (1 оригинал + 3 дубля) уже в топике
        await().atMost(30, TimeUnit.SECONDS).pollInterval(300, TimeUnit.MILLISECONDS)
                .until(() -> countRecords(KafkaConstants.PAYMENTS_EVENTS_TOPIC, orderId) == 4);
        // OrderPaid — из outbox (этап 7): ждём доставку relay'ем
        await().atMost(10, TimeUnit.SECONDS).pollInterval(300, TimeUnit.MILLISECONDS)
                .until(() -> countOrderPaid(orderId) == 1);
        Thread.sleep(2000); // дубли прочитаны и пропущены по маркеру
        // (негативные ассерты ниже стабильны после этого)

        assertThat(orderStatus(orderId)).isEqualTo("PAID");
        assertThat(countOrderPaid(orderId)).as("всё ещё ровно один OrderPaid").isEqualTo(1);
        assertThat(orderMarkerCount(orderId)).as("всё ещё один маркер в orderdb").isEqualTo(1);
        assertThat(paymentCount(orderId)).isEqualTo(1);
        assertThat(countRecords(KafkaConstants.ORDERS_EVENTS_DLT, orderId)).isZero();
    }

    /**
     * 5) Сбой «между получением события и сохранением маркера»:
     *    первая попытка падает ВНУТРИ транзакции (маркер ещё не записан) —
     *    откат, in-memory retry доставляет то же сообщение ещё раз,
     *    вторая попытка проходит. Событие НЕ потеряно, DLT пусто.
     */
    @Test
    void faultBeforeMarker_eventNotLost_processedOnRetry() throws Exception {
        armFault("/internal/simulator/fault/before-marker");
        try {
            String orderId = UUID.randomUUID().toString();
            String value = JSON.writeValueAsString(newOrderCreated(orderId));
            send(KafkaConstants.ORDERS_EVENTS_TOPIC, orderId, value, KafkaConstants.EVENT_ORDER_CREATED);

            await().atMost(30, TimeUnit.SECONDS).pollInterval(300, TimeUnit.MILLISECONDS)
                    .until(() -> "COMPLETED".equals(paymentStatus(orderId)));
            assertThat(paymentCount(orderId)).isEqualTo(1);
            assertThat(paymentMarkerCount(orderId)).isEqualTo(1);
            await().atMost(30, TimeUnit.SECONDS).pollInterval(300, TimeUnit.MILLISECONDS)
                    .until(() -> countRecords(KafkaConstants.PAYMENTS_EVENTS_TOPIC, orderId) == 1);
            Thread.sleep(1000);
            assertThat(countRecords(KafkaConstants.ORDERS_EVENTS_DLT, orderId))
                    .as("сбой отработан retry'ем — в DLT ничего").isZero();
        } finally {
            disarmFault("/internal/simulator/fault/before-marker");
        }
    }

    /**
     * 6) Сбой «между сохранением маркера и бизнес-операцией»: маркер
     *    уже вставлен (flush — INSERT выполнен в БД), но транзакция
     *    не закоммичена. Падение -> полный откат: ни маркера, ни платежа.
     *    Retry перерабатывает событие с нуля. Итог: платёж и маркер
     *    ЛИБО оба закоммичены, ЛИБО оба отсутствуют — некорректного
     *    состояния («маркер есть, платежа нет» и наоборот) нет.
     */
    @Test
    void faultAfterMarker_noInconsistentState() throws Exception {
        armFault("/internal/simulator/fault/after-marker");
        try {
            String orderId = UUID.randomUUID().toString();
            String value = JSON.writeValueAsString(newOrderCreated(orderId));
            send(KafkaConstants.ORDERS_EVENTS_TOPIC, orderId, value, KafkaConstants.EVENT_ORDER_CREATED);

            await().atMost(30, TimeUnit.SECONDS).pollInterval(300, TimeUnit.MILLISECONDS)
                    .until(() -> "COMPLETED".equals(paymentStatus(orderId)));

            // согласованность: и платёж, и маркер закоммичены вместе (1 транзакция).
            // Если бы маркер первой (упавшей) попытки выжил, вторая попытка
            // увидела existsByEventId=true, пропустила бы событие — и платежа
            // бы НЕ было (тест бы упал на paymentCount == 1).
            assertThat(paymentCount(orderId)).isEqualTo(1);
            assertThat(paymentMarkerCount(orderId)).isEqualTo(1);
            await().atMost(30, TimeUnit.SECONDS).pollInterval(300, TimeUnit.MILLISECONDS)
                    .until(() -> countRecords(KafkaConstants.PAYMENTS_EVENTS_TOPIC, orderId) == 1);
            Thread.sleep(1000);
            assertThat(countRecords(KafkaConstants.ORDERS_EVENTS_DLT, orderId)).isZero();
        } finally {
            disarmFault("/internal/simulator/fault/after-marker");
        }
    }

    /**
     * 7) Конкурентная обработка ДВУХ идентичных OrderCreated: два потока
     *    одновременно обрабатывают одно и то же eventId. Быстрая проверка
     *    existsByEventId() у обоих вернёт false — гонку разрешает
     *    unique-ограничение на event_id (второй INSERT ждёт первой
     *    транзакции и затем получает unique_violation). Результат:
     *    один Payment, один маркер, шлюз вызван один раз.
     */
    @Test
    void concurrentIdenticalOrderCreated_singlePayment_singleMarker() throws Exception {
        String orderId = UUID.randomUUID().toString();
        OrderCreatedEvent event = newOrderCreated(orderId);
        PaymentService paymentService = paymentApp.getBean(PaymentService.class);

        CountDownLatch start = new CountDownLatch(1);
        List<Payment> results = new CopyOnWriteArrayList<>();
        List<Throwable> errors = new CopyOnWriteArrayList<>();
        Runnable call = () -> {
            try {
                start.await();
                results.add(paymentService.processOrderCreated(event));
            } catch (Throwable t) {
                errors.add(t);
            }
        };
        Thread t1 = new Thread(call, "idemp-race-payment-1");
        Thread t2 = new Thread(call, "idemp-race-payment-2");
        t1.start();
        t2.start();
        start.countDown();
        t1.join(30_000);
        t2.join(30_000);

        assertThat(errors).as("поток, проигравший гонку, не бросает исключения наружу").isEmpty();
        assertThat(paymentCount(orderId)).as("ровно один Payment").isEqualTo(1);
        assertThat(paymentMarkerCount(orderId)).as("ровно один маркер eventId").isEqualTo(1);
        List<Payment> processed = results.stream().filter(Objects::nonNull).toList();
        assertThat(processed).as("ровно один поток вернул платёж, второй — null (skip)")
                .hasSize(1);
        assertThat(processed.get(0).getStatus()).isEqualTo(PaymentStatus.COMPLETED);
    }

    /**
     * 8) Конкурентная обработка ДВУХ идентичных PaymentCompleted:
     *    заказ PAID, один маркер, один OrderPaid — без исключений.
     */
    @Test
    void concurrentIdenticalPaymentCompleted_orderPaidExactlyOnce() throws Exception {
        // заказ с FAILED-платежом (шлюз отклоняет) — PaymentCompleted
        // от payment-service не придёт, гонку создаём сами
        armFault("/internal/simulator/decline-all");
        String orderId;
        try {
            orderId = createOrder("idemp-conc-pc", "100.00");
            await().atMost(30, TimeUnit.SECONDS).pollInterval(300, TimeUnit.MILLISECONDS)
                    .until(() -> "FAILED".equals(paymentStatus(orderId)));
        } finally {
            disarmFault("/internal/simulator/decline-all");
        }

        String paymentId = String.valueOf(queryPaymentDb(
                "SELECT id FROM payments WHERE order_id = ?", orderId));
        PaymentCompletedEvent event = PaymentCompletedEvent.forPayment(
                UUID.fromString(paymentId), UUID.fromString(orderId),
                new BigDecimal("100.00"), "corr-idemp-conc");

        CountDownLatch start = new CountDownLatch(1);
        List<Throwable> errors = new CopyOnWriteArrayList<>();
        Runnable call = () -> {
            try {
                start.await();
                orderService.handlePaymentCompleted(event);
            } catch (Throwable t) {
                errors.add(t);
            }
        };
        Thread t1 = new Thread(call, "idemp-race-order-1");
        Thread t2 = new Thread(call, "idemp-race-order-2");
        t1.start();
        t2.start();
        start.countDown();
        t1.join(30_000);
        t2.join(30_000);

        assertThat(errors).isEmpty();
        assertThat(orderStatus(orderId)).isEqualTo("PAID");
        assertThat(orderMarkerCount(orderId)).as("ровно один маркер eventId").isEqualTo(1);
        // OrderPaid записан в outbox транзакцией (этап 7) — ждём relay
        await().atMost(10, TimeUnit.SECONDS).pollInterval(300, TimeUnit.MILLISECONDS)
                .until(() -> countOrderPaid(orderId) == 1);
        assertThat(countOrderPaid(orderId)).as("ровно один OrderPaid").isEqualTo(1);
    }

    // ============================ ХЕЛПЕРЫ ============================

    private OrderCreatedEvent newOrderCreated(String orderId) {
        // Этап 12: 11-аргументный конструктор (+discountCode); v2 — с
        // товаром/количеством, без channel/discountCode (опционально)
        return new OrderCreatedEvent(UUID.randomUUID(), 2, UUID.fromString(orderId),
                "cust-idemp", new BigDecimal("100.00"), "product-1", 1, null, null,
                Instant.now(), "corr-idemp");
    }

    /**
     * Сырая запись в топик. Этап 8D: consumer диспетизирует по заголовку
     * x-event-type — без него запись ушла бы в DLT (UNKNOWN_EVENT_TYPE),
     * поэтому тип события передаётся явно.
     */
    private void send(String topic, String key, String value, String eventType) throws Exception {
        ProducerRecord<String, String> rec = new ProducerRecord<>(topic, key, value);
        rec.headers().add(KafkaConstants.EVENT_TYPE_HEADER,
                eventType.getBytes(StandardCharsets.UTF_8));
        kafkaTemplate.send(rec)
                .get(15, TimeUnit.SECONDS);
    }

    /**
     * Количество записей с данным key (и фильтром по value) в топике:
     * consumer-группа «на разовый» groupId читает топик от самого начала
     * до текущего end-offset.
     */
    private int countRecords(String topic, String key) {
        return countRecords(topic, key, v -> true);
    }

    private int countRecords(String topic, String key, Predicate<String> valueFilter) {
        long total = endOffset(topic);
        int count = 0;
        long deadline = System.currentTimeMillis() + 15_000;
        try (KafkaConsumer<String, String> consumer =
                     rawConsumer(topic, "it-count-" + UUID.randomUUID())) {
            long seen = 0;
            while (seen < total && System.currentTimeMillis() < deadline) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
                for (ConsumerRecord<String, String> r : records) {
                    if (key.equals(r.key()) && valueFilter.test(r.value())) {
                        count++;
                    }
                }
                seen += records.count();
            }
        }
        return count;
    }

    /** Сумма end-offset'ов всех партиций топика (0, если топика нет). */
    private long endOffset(String topic) {
        try (Admin admin = Admin.create(Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers()))) {
            Set<String> topics = admin.listTopics().names().get(10, TimeUnit.SECONDS);
            if (!topics.contains(topic)) {
                return 0;
            }
            List<TopicPartition> partitions = admin.describeTopics(List.of(topic))
                    .topicNameValues().get(topic).get(10, TimeUnit.SECONDS)
                    .partitions().stream()
                    .map(info -> new TopicPartition(topic, info.partition()))
                    .toList();
            Map<TopicPartition, OffsetSpec> specs = new HashMap<>();
            for (TopicPartition tp : partitions) {
                specs.put(tp, OffsetSpec.latest());
            }
            Map<TopicPartition, org.apache.kafka.clients.admin.ListOffsetsResult.ListOffsetsResultInfo> end =
                    admin.listOffsets(specs).all().get(10, TimeUnit.SECONDS);
            return end.values().stream()
                    .mapToLong(org.apache.kafka.clients.admin.ListOffsetsResult.ListOffsetsResultInfo::offset)
                    .sum();
        } catch (Exception e) {
            throw new AssertionError("Cannot read end offsets of topic " + topic, e);
        }
    }

    /** Значение первой записи топика с данным key. */
    private String firstRecordValue(String topic, String key) {
        KafkaConsumer<String, String> consumer = rawConsumer(topic, "it-read-" + UUID.randomUUID());
        try {
            return await().atMost(30, TimeUnit.SECONDS).pollInterval(300, TimeUnit.MILLISECONDS)
                    .until(() -> {
                        ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
                        for (ConsumerRecord<String, String> r : records) {
                            if (key.equals(r.key())) {
                                return r.value();
                            }
                        }
                        return null;
                    }, Objects::nonNull);
        } finally {
            consumer.close();
        }
    }

    private KafkaConsumer<String, String> rawConsumer(String topic, String group) {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, group);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);
        consumer.subscribe(List.of(topic));
        return consumer;
    }

    /**
     * OrderPaid среди событий orders.events с данным key:
     * есть поле "amount" и НЕТ "customerId" (у OrderCreated — есть,
     * у OrderCancelled — нет ни того, ни другого).
     */
    private int countOrderPaid(String orderId) {
        return countRecords(KafkaConstants.ORDERS_EVENTS_TOPIC, orderId,
                v -> v.contains("\"amount\"") && !v.contains("\"customerId\""));
    }

    /** Числовой запрос к orderdb (main-контекст подключён к orderdb). */
    private int orderMarkerCount(String orderId) {
        return jdbc.queryForObject(
                "SELECT count(*) FROM processed_payment_events WHERE order_id = ?",
                Integer.class, orderId);
    }

    /** Запрос к paymentdb прямым JDBC-подключением (второе datasource-БД). */
    private Object queryPaymentDb(String sql, String orderId) {
        try (Connection c = DriverManager.getConnection(jdbcUrl("paymentdb"),
                                                     PG.getUsername(), PG.getPassword());
             PreparedStatement ps = c.prepareStatement(sql)) {
            ps.setObject(1, UUID.fromString(orderId));
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getObject(1);
            }
        } catch (Exception e) {
            throw new AssertionError("Cannot inspect paymentdb", e);
        }
    }

    private String paymentStatus(String orderId) {
        Object status = queryPaymentDb("SELECT status FROM payments WHERE order_id = ?", orderId);
        return status == null ? null : status.toString();
    }

    private int paymentCount(String orderId) {
        return ((Number) queryPaymentDb(
                "SELECT count(*) FROM payments WHERE order_id = ?", orderId)).intValue();
    }

    private int paymentMarkerCount(String orderId) {
        return ((Number) queryPaymentDb(
                "SELECT count(*) FROM processed_order_events WHERE order_id = ?", orderId)).intValue();
    }

    private void armFault(String path) {
        TestRestTemplate paymentRest = new TestRestTemplate();
        assertThat(paymentRest.exchange(paymentBaseUrl + path,
                HttpMethod.POST, null, Void.class).getStatusCode().value()).isEqualTo(204);
    }

    private void disarmFault(String path) {
        TestRestTemplate paymentRest = new TestRestTemplate();
        paymentRest.exchange(paymentBaseUrl + path,
                HttpMethod.DELETE, null, Void.class);
    }

    private String createOrder(String customerId, String amount) {
        ResponseEntity<Map> created = rest.postForEntity("/api/orders",
                body(Map.of("customerId", customerId, "amount", new BigDecimal(amount))),
                Map.class);
        assertThat(created.getStatusCode().value()).isEqualTo(201);
        return created.getBody().get("id").toString();
    }

    private String orderStatus(String orderId) {
        return rest.getForEntity("/api/orders/" + orderId, Map.class)
                .getBody().get("status").toString();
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
        if (KAFKA.isRunning()) {
            KAFKA.stop();
        }
        if (PG.isRunning()) {
            PG.stop();
        }
    }
}
