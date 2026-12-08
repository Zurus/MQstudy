package com.example.mq.payment.api;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.example.mq.common.KafkaConstants;
import com.example.mq.common.OrderCreatedEvent;
import com.example.mq.common.dlq.DlqMetrics;
import com.example.mq.common.metrics.ConsumerMetrics;
import com.example.mq.payment.PaymentApplication;
import com.example.mq.payment.service.PaymentService;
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
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIf;
import org.slf4j.LoggerFactory;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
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
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * E2E-тест ЭТАПА 10 (финальный учебный инцидент) на реальном Kafka +
 * PostgreSQL (Testcontainers) с ДВУМЯ экземплярами payment-service в одной
 * consumer group (payments-group) — как в production: масштабирование
 * репликами, а не очередями.
 *
 * <p>Полная картина инцидента (шаги ТЗ):
 * <ol>
 *   <li>большой поток заказов — система справляется: все оплачены,
 *       lag=0, DLT чист — {@link #largeTraffic_noEventLoss};</li>
 *   <li>payment-service МЕДЛЕННЫЙ: lag НАБЛЮДАЕМО РАСТЁТ, сообщения
 *       копятся в Kafka и не теряются; после «лечения» backlog сгорает
 *       — {@link #slowConsumer_lagGrows_noLoss};</li>
 *   <li>один экземпляр ПАДАЕТ: consumer group REBALANCE'ится (2 -> 1),
 *       оставшийся забирает его партиции; рестарт — второй rebalance
 *       (1 -> 2); ни потерь, ни дублей
 *       — {@link #instanceCrash_rebalance_noEventLoss};</li>
 *   <li>повторная доставка (redelivery) НЕ создаёт дублей: ровно один
 *       платёж/маркер/PaymentCompleted, «след» в логах
 *       — {@link #redelivery_noDuplicates};</li>
 *   <li>POISON-сообщение (битое тело) уходит в DLT (INVALID_JSON) и НЕ
 *       блокирует остальные — в т.ч. заказ в той же партиции, что и яд
 *       — {@link #poisonMessage_dlqAndNoBlocking};</li>
 *   <li>ПАДЕНИЕ KAFKA: после рестарта брокера новые события доставлены,
 *       старые не переработаны — {@link #kafkaFailure_noLossNoDuplicates};</li>
 *   <li>ПАДЕНИЕ POSTGRESQL: события уходят в DLT (RETRY_EXHAUSTED);
 *       после возврата БД точечный replay из DLT — ровно один раз
 *       — {@link #postgresFailure_eventsToDlt_thenReplay};</li>
 *   <li>метрики ОТПРАВИЛИ СИГНАЛ (lag, dlq.events, errors), после
 *       устранения причин система вернулась к норме
 *       — {@link #metricsReflectIncident_andSystemRecovers}.</li>
 * </ol>
 *
 * <p>Идемпотентность — по eventId (этап 6): at-least-once + маркеры =
 * «ровно один эффект» на уровне бизнес-состояния (нет ни потерянных
 * денег, ни двойных платежей).
 *
 * <p>Без Docker-демона класс пропускается (DockerCondition).
 */
@EnabledIf("com.example.mq.payment.test.DockerCondition#isDockerAvailable")
class FinalIncidentIntegrationTest {

    static final PostgreSQLContainer<?> PG =
            new PostgreSQLContainer<>("postgres:16-alpine").withDatabaseName("paymentdb");

    static final KafkaContainer KAFKA = new KafkaContainer(
            DockerImageName.parse("apache/kafka:3.7.0"));

    /** Экземпляр A (живёт весь тест) и B (падаем/восстанавливаем). */
    static ConfigurableApplicationContext appA;
    static ConfigurableApplicationContext appB;
    static Producer<String, String> producer;

    /** Ловим INFO-строки "DUPLICATE OrderCreated" (наблюдаемость дублей). */
    static ListAppender<ILoggingEvent> duplicateAppender;

    /** Пик lag, наблюдавшийся за все тесты («инцидент виден в метриках»). */
    static final AtomicLong lagPeak = new AtomicLong(0);

    static final ObjectMapper MAPPER = new ObjectMapper()
            .findAndRegisterModules()
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);

    /** Тело poison: не JSON — consumer НИКОГДА не сможет его разобрать. */
    static final String POISON_BODY =
            "{{{this is not valid json — poison message (stage 10)";

    static {
        if (DockerClientFactory.instance().isDockerAvailable()) {
            PG.start();
            KAFKA.start();
            startApp("A");
            startApp("B");

            Map<String, Object> props = new HashMap<>();
            props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
            props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
            props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
            props.put(ProducerConfig.ACKS_CONFIG, "all");
            producer = new KafkaProducer<>(props);

            // «Дубли» видны в логах: ловим INFO PaymentService из обоих
            // экземпляров (одна JVM, один логгер).
            duplicateAppender = new ListAppender<>();
            duplicateAppender.start();
            ((Logger) LoggerFactory.getLogger(PaymentService.class)).addAppender(duplicateAppender);
        }
    }

    private static ConfigurableApplicationContext app(String name) {
        return "A".equals(name) ? appA : appB;
    }

    private static PaymentSimulator simulator(String name) {
        return app(name).getBean(PaymentSimulator.class);
    }

    /** Метрики consumer'а (lag — group-уровневая, подходит любой экземпляр). */
    private static ConsumerMetrics metrics(String name) {
        return app(name).getBean(ConsumerMetrics.class);
    }

    private static DlqMetrics dlqMetrics(String name) {
        return app(name).getBean(DlqMetrics.class);
    }

    private static String baseUrl(String name) {
        return "http://localhost:"
                + app(name).getEnvironment().getProperty("local.server.port", Integer.class);
    }

    /**
     * Экземпляр payment-service (Kafka-режим, общая consumer group
     * payments-group, общая БД). Быстрый bounded retry (100мс x2) —
     * transient-сбои быстро уходят в DLT; lag-выборка 500мс — тесты
     * видят рост/падение lag; INFO-логи пакета payment — строки
     * "DUPLICATE OrderCreated" попадают в appender.
     */
    private static void startApp(String name) {
        ConfigurableApplicationContext ctx = new SpringApplicationBuilder(PaymentApplication.class)
                .web(WebApplicationType.SERVLET)
                .run(
                        "--server.port=0",
                        "--app.rabbitmq.enabled=false",
                        "--app.kafka.enabled=true",
                        "--spring.kafka.bootstrap-servers=" + KAFKA.getBootstrapServers(),
                        "--spring.datasource.url=" + PG.getJdbcUrl().replace("/postgres", "/paymentdb"),
                        "--spring.datasource.username=" + PG.getUsername(),
                        "--spring.datasource.password=" + PG.getPassword(),
                        "--app.mq.retry.backoff-base=100ms",
                        "--app.mq.retry.max-retries=2",
                        "--app.mq.metrics.sampler-interval=500",
                        "--logging.level.root=WARN",
                        "--logging.level.com.example.mq.payment=INFO");
        if ("A".equals(name)) {
            appA = ctx;
        } else {
            appB = ctx;
        }
    }

    @BeforeEach
    void ensureHealthy() {
        // Каждый тест самодостаточен: если предыдущий оставил экземпляр
        // мёртвым — поднимаем обратно и ждём, пока группа снова соберётся
        // из двух участников.
        if (appA == null || !appA.isActive()) {
            startApp("A");
        }
        if (appB == null || !appB.isActive()) {
            startApp("B");
        }
        simulator("A").clearSlowDown();
        simulator("B").clearSlowDown();
        await().atMost(60, TimeUnit.SECONDS).pollInterval(500, TimeUnit.MILLISECONDS)
                .until(() -> activeConsumers() == 2);
    }

    @AfterAll
    static void shutdown() {
        if (duplicateAppender != null) {
            ((Logger) LoggerFactory.getLogger(PaymentService.class)).detachAppender(duplicateAppender);
            duplicateAppender.stop();
        }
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

    /** Число участников consumer group (по метрике sampler'а, 500 мс). */
    private static int activeConsumers() {
        return appA != null && appA.isActive() ? metrics("A").activeConsumers() : 0;
    }

    private static void trackLagPeak() {
        if (appA != null && appA.isActive()) {
            lagPeak.set(Math.max(lagPeak.get(), metrics("A").totalLag()));
        }
    }

    /** Строки "DUPLICATE OrderCreated" в логах (след повторной доставки). */
    private static int duplicateLogCount() {
        if (duplicateAppender == null) {
            return 0;
        }
        int count = 0;
        for (ILoggingEvent e : duplicateAppender.list) {
            if (e.getFormattedMessage().contains("DUPLICATE OrderCreated")) {
                count++;
            }
        }
        return count;
    }

    // ============================ ТЕСТЫ ============================

    /**
     * 1) БОЛЬШОЙ ПОТОК (шаг 1 инцидента: «поступает большой поток
     * заказов»): 120 заказов залпом — система справляется: все заказы
     * оплачены (COMPLETED), lag вернулся к 0, в DLT ничего не упало
     * (никаких потерь).
     */
    @Test
    void largeTraffic_noEventLoss() throws Exception {
        List<UUID> orderIds = new ArrayList<>();
        for (int i = 0; i < 120; i++) {
            UUID id = UUID.randomUUID();
            orderIds.add(id);
            produceOrderCreated(id, "cust-10-bulk-" + i);
        }

        await().atMost(120, TimeUnit.SECONDS).pollInterval(500, TimeUnit.MILLISECONDS)
                .until(() -> completedCount(orderIds) >= orderIds.size());
        await().atMost(30, TimeUnit.SECONDS).pollInterval(500, TimeUnit.MILLISECONDS)
                .until(() -> metrics("A").totalLag() == 0);

        // Ни одно сообщение не потерялось: в DLT по нашим ключам пусто
        Map<String, Integer> dlt = countByKeys(KafkaConstants.ORDERS_EVENTS_DLT,
                orderIds.stream().map(UUID::toString).toList(), null);
        dlt.forEach((orderId, count) -> assertThat(count)
                .as("заказ %s: в DLT ничего не упало", orderId).isZero());
    }

    /**
     * 2) МЕДЛЕННЫЙ CONSUMER (шаги 2-3: «payment-service стал медленным,
     * lag начал расти»): шлюз тормозит 500 мс/вызов на обоих экземплярах;
     * 30 заказов залпом -> lag НАБЛЮДАЕМО РАСТЁТ (mq.consumer.lag),
     * сообщения копятся в Kafka. После «лечения» (slowdown снят) backlog
     * сгорает: все 30 обработаны, lag=0, в DLT ничего нет — ни одно
     * сообщение не потеряно.
     */
    @Test
    void slowConsumer_lagGrows_noLoss() throws Exception {
        List<UUID> orderIds = new ArrayList<>();
        for (int i = 0; i < 30; i++) {
            orderIds.add(UUID.randomUUID());
        }

        simulator("A").slowDown(500);
        simulator("B").slowDown(500);
        try {
            for (UUID id : orderIds) {
                produceOrderCreated(id, "cust-10-slow");
            }
            // lag наблюдаемо вырос (backlog копится в Kafka)
            await().atMost(30, TimeUnit.SECONDS).pollInterval(300, TimeUnit.MILLISECONDS)
                    .until(() -> {
                        trackLagPeak();
                        return metrics("A").totalLag() >= 10;
                    });
            assertThat(lagPeak.get()).isGreaterThanOrEqualTo(10);
        } finally {
            simulator("A").clearSlowDown();
            simulator("B").clearSlowDown();
        }

        // «после лечения»: backlog сгорает, ни одно сообщение не потеряно
        await().atMost(120, TimeUnit.SECONDS).pollInterval(500, TimeUnit.MILLISECONDS)
                .until(() -> completedCount(orderIds) >= orderIds.size());
        await().atMost(30, TimeUnit.SECONDS).pollInterval(500, TimeUnit.MILLISECONDS)
                .until(() -> metrics("A").totalLag() == 0);

        Map<String, Integer> dlt = countByKeys(KafkaConstants.ORDERS_EVENTS_DLT,
                orderIds.stream().map(UUID::toString).toList(), null);
        dlt.forEach((orderId, count) -> assertThat(count)
                .as("заказ %s: в DLT ничего не упало", orderId).isZero());
    }

    /**
     * 3) ПАДЕНИЕ ЭКЗЕМПЛЯРА + REBALANCE (шаги 4-6: «один инстанс
     * payment-service падает, происходит rebalance consumer group»):
     * экземпляр B «умирает» (контекст закрыт) — consumer покидает
     * группу, rebalance 2 -> 1, экземпляр A забирает его партиции.
     * Заказы, созданные ПОКА B МЁРТВ, не теряются: все оплачены A.
     * Рестарт B — второй rebalance (1 -> 2): in-flight доставки могут
     * прийти повторно (at-least-once) — идемпотентность гасит: на все
     * 20 заказов ровно по одному платежу/маркеру/PaymentCompleted.
     */
    @Test
    void instanceCrash_rebalance_noEventLoss() throws Exception {
        List<UUID> before = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            before.add(UUID.randomUUID());
        }
        for (UUID id : before) {
            produceOrderCreated(id, "cust-10-crash-before");
        }
        await().atMost(60, TimeUnit.SECONDS).pollInterval(300, TimeUnit.MILLISECONDS)
                .until(() -> completedCount(before) >= before.size());
        await().atMost(30, TimeUnit.SECONDS).pollInterval(500, TimeUnit.MILLISECONDS)
                .until(() -> metrics("A").totalLag() == 0);

        // Экземпляр B «падает»: consumer покидает группу, rebalance 2 -> 1
        appB.close();
        appB = null;
        await().atMost(30, TimeUnit.SECONDS).pollInterval(500, TimeUnit.MILLISECONDS)
                .until(() -> activeConsumers() == 1);

        // Заказы, пока B мёртв: забирает A — не теряются
        List<UUID> during = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            during.add(UUID.randomUUID());
        }
        for (UUID id : during) {
            produceOrderCreated(id, "cust-10-crash-during");
        }
        await().atMost(60, TimeUnit.SECONDS).pollInterval(500, TimeUnit.MILLISECONDS)
                .until(() -> completedCount(during) >= during.size());
        await().atMost(30, TimeUnit.SECONDS).pollInterval(500, TimeUnit.MILLISECONDS)
                .until(() -> metrics("A").totalLag() == 0);

        // Рестарт B: второй rebalance (1 -> 2)
        startApp("B");
        await().atMost(60, TimeUnit.SECONDS).pollInterval(500, TimeUnit.MILLISECONDS)
                .until(() -> activeConsumers() == 2);

        List<UUID> after = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            after.add(UUID.randomUUID());
        }
        for (UUID id : after) {
            produceOrderCreated(id, "cust-10-crash-after");
        }
        await().atMost(60, TimeUnit.SECONDS).pollInterval(500, TimeUnit.MILLISECONDS)
                .until(() -> completedCount(after) >= after.size());
        await().atMost(30, TimeUnit.SECONDS).pollInterval(500, TimeUnit.MILLISECONDS)
                .until(() -> metrics("A").totalLag() == 0);

        List<UUID> all = new ArrayList<>();
        all.addAll(before);
        all.addAll(during);
        all.addAll(after);
        assertExactlyOncePerOrder(all);
    }

    /**
     * 4) ПОВТОРНАЯ ДОСТАВКА (шаг 6: «часть сообщений доставляется
     * повторно»): та же запись OrderCreated (тот же eventId, тот же
     * key) доставляется ТРИЖДЫ — ровно ОДИН платёж, ОДИН маркер
     * eventId, ОДИН PaymentCompleted на заказ. Деньги не дублируются,
     * остальные заказы не блокируются. След повторной доставки виден в
     * логах: строка "DUPLICATE OrderCreated" (2 лишних доставки на
     * заказ — всего 10).
     */
    @Test
    void redelivery_noDuplicates() throws Exception {
        int duplicateLogsBefore = duplicateLogCount();

        List<UUID> orderIds = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            orderIds.add(UUID.randomUUID());
        }
        for (UUID id : orderIds) {
            OrderCreatedEvent event = newOrderCreated(id, "cust-10-redeliver");
            // три доставки одной и той же записи (at-least-once)
            produceOrderCreatedRaw(id, event);
            produceOrderCreatedRaw(id, event);
            produceOrderCreatedRaw(id, event);
        }

        await().atMost(60, TimeUnit.SECONDS).pollInterval(300, TimeUnit.MILLISECONDS)
                .until(() -> completedCount(orderIds) >= orderIds.size());
        await().atMost(30, TimeUnit.SECONDS).pollInterval(500, TimeUnit.MILLISECONDS)
                .until(() -> metrics("A").totalLag() == 0);

        assertExactlyOncePerOrder(orderIds);

        // наблюдаемость: лишние доставки залогированы как дубликаты
        await().atMost(20, TimeUnit.SECONDS).pollInterval(300, TimeUnit.MILLISECONDS)
                .until(() -> duplicateLogCount() - duplicateLogsBefore >= 2 * orderIds.size());
    }

    /**
     * 5) POISON-СООБЩЕНИЕ (шаги 7-8: «одно сообщение оказывается
     * poison message, попадает в dead-letter topic»): запись с битым
     * телом (не JSON) и заголовком x-event-type=OrderCreated уходит в
     * DLT (orders.events.dlt, reason INVALID_JSON) — и НИЧЕГО больше
     * не блокирует: «здоровый» заказ с тем же key (та же партиция, в
     * логе ПОСЛЕ яда) обработан, заказы в других партициях обработаны.
     * В DLT ровно ОДНА запись яда (не бесконечные повторы), метрика
     * mq.dlq.events выросла.
     */
    @Test
    void poisonMessage_dlqAndNoBlocking() throws Exception {
        long dlqBefore = dlqMetrics("A").dlqEvents(KafkaConstants.ORDERS_EVENTS_DLT)
                + dlqMetrics("B").dlqEvents(KafkaConstants.ORDERS_EVENTS_DLT);

        // poison: свой key (UUID) — та же партиция, что у «follow-up» заказа
        UUID poisonOrderId = UUID.randomUUID();
        producePoison(poisonOrderId);

        // «здоровый» заказ с тем же key: в логе партиции ПОСЛЕ яда
        produceOrderCreated(poisonOrderId, "cust-10-poison-follow");

        // «чужие» заказы (другие партиции)
        List<UUID> others = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            others.add(UUID.randomUUID());
        }
        for (UUID id : others) {
            produceOrderCreated(id, "cust-10-poison-others");
        }

        // poison в DLT (reason INVALID_JSON, source orders.events)
        await().atMost(30, TimeUnit.SECONDS).pollInterval(500, TimeUnit.MILLISECONDS)
                .until(() -> dltCountByKey(poisonOrderId.toString()) >= 1);
        Map<String, Object> poisonRecord = dltRecordByKey(poisonOrderId.toString());
        assertThat(String.valueOf(poisonRecord.get("reasonCode")))
                .as("причина попадания яда в DLT").isEqualTo("INVALID_JSON");
        assertThat(String.valueOf(poisonRecord.get("sourceTopic")))
                .isEqualTo(KafkaConstants.ORDERS_EVENTS_TOPIC);

        // заказ «за» poison'ом обработан (партиция не заблокирована)
        await().atMost(60, TimeUnit.SECONDS).pollInterval(500, TimeUnit.MILLISECONDS)
                .until(() -> completedCount(List.of(poisonOrderId)) >= 1);
        await().atMost(60, TimeUnit.SECONDS).pollInterval(500, TimeUnit.MILLISECONDS)
                .until(() -> completedCount(others) >= others.size());
        await().atMost(30, TimeUnit.SECONDS).pollInterval(500, TimeUnit.MILLISECONDS)
                .until(() -> metrics("A").totalLag() == 0);

        // ровно один эффект на заказ; яд — ровно одна запись в DLT
        assertExactlyOncePerOrder(List.of(poisonOrderId), false);
        assertExactlyOncePerOrder(others, true);
        assertThat(dltCountByKey(poisonOrderId.toString()))
                .as("яда в DLT ровно одна запись (bounded, не цикл повторов)")
                .isEqualTo(1);
        long dlqAfter = dlqMetrics("A").dlqEvents(KafkaConstants.ORDERS_EVENTS_DLT)
                + dlqMetrics("B").dlqEvents(KafkaConstants.ORDERS_EVENTS_DLT);
        assertThat(dlqAfter)
                .as("метрика mq.dlq.events зафиксировала poison").isGreaterThan(dlqBefore);
    }

    /**
     * 6) ПАДЕНИЕ KAFKA (уязвимость: «сбой Kafka»): брокер остановлен.
     * Во время outage сообщения не доставляются (тестовый producer тоже
     * офлайн). После рестарта брокера: consumer'ы reconnectятся, новые
     * заказы доставлены; старые заказы НЕ переработаны повторно —
     * ни потерь, ни дублей (offsets закоммичены, данные в контейнере).
     */
    @Test
    void kafkaFailure_noLossNoDuplicates() throws Exception {
        List<UUID> before = List.of(UUID.randomUUID(), UUID.randomUUID());
        for (UUID id : before) {
            produceOrderCreated(id, "cust-10-kafka-before");
        }
        await().atMost(60, TimeUnit.SECONDS).pollInterval(300, TimeUnit.MILLISECONDS)
                .until(() -> completedCount(before) >= before.size());
        await().atMost(30, TimeUnit.SECONDS).pollInterval(500, TimeUnit.MILLISECONDS)
                .until(() -> metrics("A").totalLag() == 0);

        KAFKA.stop();
        try {
            Thread.sleep(2000); // outage: consumer'ы/producer «в тишине»
        } finally {
            KAFKA.start();
        }
        await().atMost(60, TimeUnit.SECONDS).pollInterval(1000, TimeUnit.MILLISECONDS)
                .until(() -> activeConsumers() == 2);

        List<UUID> after = List.of(UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID());
        for (UUID id : after) {
            produceOrderCreated(id, "cust-10-kafka-after");
        }

        List<UUID> all = new ArrayList<>();
        all.addAll(before);
        all.addAll(after);
        await().atMost(90, TimeUnit.SECONDS).pollInterval(500, TimeUnit.MILLISECONDS)
                .until(() -> completedCount(all) >= all.size());
        await().atMost(30, TimeUnit.SECONDS).pollInterval(500, TimeUnit.MILLISECONDS)
                .until(() -> metrics("A").totalLag() == 0);
        assertExactlyOncePerOrder(all);
    }

    /**
     * 7) ПАДЕНИЕ POSTGRESQL (уязвимость: «сбой PostgreSQL»): БД мертва,
     * брокер жив. OrderCreated не может быть обработан: bounded retry
     * исчерпан -> DLT (RETRY_EXHAUSTED) — сообщения НЕ потеряны (в DLT,
     * ack отправлен, партиция не заблокирована). БД вернулась: ТОЧЕЧНЫЙ
     * replay из DLT (по eventIds) обрабатывает каждое событие ровно раз;
     * повторный replay тех же eventIds — бизнес no-op (идемпотентный
     * replay).
     */
    @Test
    void postgresFailure_eventsToDlt_thenReplay() throws Exception {
        List<UUID> orderIds = new ArrayList<>();
        List<UUID> eventIds = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            orderIds.add(UUID.randomUUID());
        }
        PG.stop();
        try {
            for (UUID orderId : orderIds) {
                OrderCreatedEvent event = newOrderCreated(orderId, "cust-10-pg");
                eventIds.add(event.eventId());
                produceOrderCreatedRaw(orderId, event);
            }
            // БД мертва: bounded retry (2) исчерпан -> каждое событие в DLT
            await().atMost(90, TimeUnit.SECONDS).pollInterval(500, TimeUnit.MILLISECONDS)
                    .until(() -> dltCountForEventIds(eventIds) >= eventIds.size());
        } finally {
            PG.start();
        }
        // БД снова принимает соединения (Hikari reconnect)
        await().atMost(90, TimeUnit.SECONDS).pollInterval(1000, TimeUnit.MILLISECONDS)
                .until(() -> {
                    try {
                        completedCount(orderIds);
                        return true;
                    } catch (Exception e) {
                        return false;
                    }
                });

        // Причина в DLT: RETRY_EXHAUSTED (transient сбой, не «данные»)
        Map<String, Object> record = dltRecordByEventId(eventIds.get(0).toString());
        assertThat(String.valueOf(record.get("reasonCode"))).isEqualTo("RETRY_EXHAUSTED");

        // Точечный replay: только наши eventIds (RUNBOOK-8F: не «всё сразу»)
        TestRestTemplate rest = new TestRestTemplate();
        Map<String, Object> body = Map.of("eventIds",
                eventIds.stream().map(UUID::toString).toList());
        ResponseEntity<Map> replayed = rest.exchange(
                baseUrl("A") + "/internal/dlq/" + KafkaConstants.ORDERS_EVENTS_DLT + "/replay",
                HttpMethod.POST,
                new HttpEntity<>(body, jsonHeaders()),
                Map.class);
        assertThat(replayed.getStatusCode().value()).isEqualTo(200);
        assertThat(((Number) replayed.getBody().get("republished")).intValue())
                .as("все 3 записи републицированы").isEqualTo(eventIds.size());

        await().atMost(60, TimeUnit.SECONDS).pollInterval(500, TimeUnit.MILLISECONDS)
                .until(() -> completedCount(orderIds) >= orderIds.size());
        // DLT append-only: исходные записи остаются — чистоту DLT не ждём
        assertExactlyOncePerOrder(orderIds, false);

        // Повторный replay тех же eventIds: републикация есть, но эффект
        // не дублируется (маркер eventId гасит)
        ResponseEntity<Map> replayedAgain = rest.exchange(
                baseUrl("A") + "/internal/dlq/" + KafkaConstants.ORDERS_EVENTS_DLT + "/replay",
                HttpMethod.POST,
                new HttpEntity<>(body, jsonHeaders()),
                Map.class);
        assertThat(replayedAgain.getStatusCode().value()).isEqualTo(200);
        Thread.sleep(3000); // время «лишним» доставкам (если были)
        assertExactlyOncePerOrder(orderIds, false);
    }

    /**
     * 8) МЕТРИКИ ОТРАЖАЮТ ИНЦИДЕНТ + ВОССТАНОВЛЕНИЕ (шаги 9-12:
     * «система обязана вернуть деньги, не дублировать платежи, не
     * блокировать остальные заказы» + наблюдаемость): мини-инцидент
     * (slowdown + poison) оставляет след в метриках: пик lag > 0,
     * mq.dlq.events и mq.consumer.errors выросли, lag виден в
     * /actuator/metrics (Prometheus может скрапить). После устранения
     * причин: lag=0, группа снова из 2 участников, новые заказы
     * обрабатываются, GET /internal/recovery жив — система вернулась
     * к нормальной работе.
     */
    @Test
    void metricsReflectIncident_andSystemRecovers() throws Exception {
        long dlqBefore = dlqMetrics("A").dlqEvents(KafkaConstants.ORDERS_EVENTS_DLT)
                + dlqMetrics("B").dlqEvents(KafkaConstants.ORDERS_EVENTS_DLT);
        long errorsBefore = metrics("A").totalErrors() + metrics("B").totalErrors();

        // --- ИНЦИДЕНТ: медленные consumer'ы + poison ---
        simulator("A").slowDown(400);
        simulator("B").slowDown(400);
        try {
            for (int i = 0; i < 20; i++) {
                produceOrderCreated(UUID.randomUUID(), "cust-10-metrics");
            }
            await().atMost(30, TimeUnit.SECONDS).pollInterval(300, TimeUnit.MILLISECONDS)
                    .until(() -> {
                        trackLagPeak();
                        return metrics("A").totalLag() >= 10;
                    });
        } finally {
            simulator("A").clearSlowDown();
            simulator("B").clearSlowDown();
        }

        UUID poisonOrderId = UUID.randomUUID();
        producePoison(poisonOrderId);
        await().atMost(30, TimeUnit.SECONDS).pollInterval(500, TimeUnit.MILLISECONDS)
                .until(() -> dltCountByKey(poisonOrderId.toString()) >= 1);

        // --- ВОССТАНОВЛЕНИЕ: backlog сгорел, новые заказы обрабатываются ---
        await().atMost(90, TimeUnit.SECONDS).pollInterval(500, TimeUnit.MILLISECONDS)
                .until(() -> metrics("A").totalLag() == 0);
        UUID fresh = UUID.randomUUID();
        produceOrderCreated(fresh, "cust-10-recovered");
        await().atMost(60, TimeUnit.SECONDS).pollInterval(500, TimeUnit.MILLISECONDS)
                .until(() -> completedCount(List.of(fresh)) >= 1);

        // --- инцидент виден в метриках ---
        assertThat(lagPeak.get())
                .as("lag рос во время инцидента (mq.consumer.lag)").isGreaterThan(0);
        long dlqAfter = dlqMetrics("A").dlqEvents(KafkaConstants.ORDERS_EVENTS_DLT)
                + dlqMetrics("B").dlqEvents(KafkaConstants.ORDERS_EVENTS_DLT);
        assertThat(dlqAfter)
                .as("mq.dlq.events зафиксировала poison").isGreaterThan(dlqBefore);
        assertThat(metrics("A").totalErrors() + metrics("B").totalErrors())
                .as("mq.consumer.errors зафиксировала poison").isGreaterThan(errorsBefore);

        // lag-метрика доступна через actuator (её скрапит Prometheus)
        TestRestTemplate rest = new TestRestTemplate();
        ResponseEntity<Map> lagMetric =
                rest.getForEntity(baseUrl("A") + "/actuator/metrics/mq.consumer.lag", Map.class);
        assertThat(lagMetric.getStatusCode().value()).isEqualTo(200);
        assertThat(lagMetric.getBody().get("measurements")).isInstanceOf(List.class);

        // --- система вернулась в норму ---
        assertThat(activeConsumers()).as("в группе снова 2 участника").isEqualTo(2);
        ResponseEntity<Map> summary =
                rest.getForEntity(baseUrl("A") + "/internal/recovery", Map.class);
        assertThat(summary.getStatusCode().value()).isEqualTo(200);
        assertThat(summary.getBody().get("service")).isEqualTo("payment-service");
        assertThat(summary.getBody().get("dlq")).isInstanceOf(Map.class);
    }

    // ============================ HELPERS ============================

    /** Публикует poison-запись (тело — не JSON, тип OrderCreated). */
    private static void producePoison(UUID orderId) throws Exception {
        ProducerRecord<String, String> poison = new ProducerRecord<>(
                KafkaConstants.ORDERS_EVENTS_TOPIC, orderId.toString(), POISON_BODY);
        poison.headers().add(KafkaConstants.EVENT_TYPE_HEADER,
                KafkaConstants.EVENT_ORDER_CREATED.getBytes(StandardCharsets.UTF_8));
        producer.send(poison).get(10, TimeUnit.SECONDS);
    }

    private static OrderCreatedEvent newOrderCreated(UUID orderId, String customer) {
        return OrderCreatedEvent.forOrder(orderId, customer, new BigDecimal("100.00"),
                "product-10", 1, "corr-10-" + orderId);
    }

    private static void produceOrderCreated(UUID orderId, String customer) throws Exception {
        produceOrderCreatedRaw(orderId, newOrderCreated(orderId, customer));
    }

    private static void produceOrderCreatedRaw(UUID orderId, OrderCreatedEvent event)
            throws Exception {
        ProducerRecord<String, String> rec = new ProducerRecord<>(
                KafkaConstants.ORDERS_EVENTS_TOPIC, orderId.toString(),
                MAPPER.writeValueAsString(event));
        rec.headers().add(KafkaConstants.EVENT_TYPE_HEADER,
                KafkaConstants.EVENT_ORDER_CREATED.getBytes(StandardCharsets.UTF_8));
        producer.send(rec).get(10, TimeUnit.SECONDS);
    }

    /**
     * «Ровно один» для набора заказов: 1 платёж COMPLETED, 1 eventId-
     * маркер и 1 PaymentCompleted на заказ. DLT-чистоту проверяем, только
     * если она ожидается (DLT append-only: после replay исходные записи
     * там остаются — expectDltClean=false).
     */
    private static void assertExactlyOncePerOrder(List<UUID> orderIds) throws Exception {
        assertExactlyOncePerOrder(orderIds, true);
    }

    private static void assertExactlyOncePerOrder(List<UUID> orderIds, boolean expectDltClean)
            throws Exception {
        List<String> keys = orderIds.stream().map(UUID::toString).toList();
        for (String key : keys) {
            assertThat(countRowsIn("SELECT count(*) FROM payments WHERE order_id = ?", key))
                    .as("заказ %s: ровно один платёж", key).isEqualTo(1);
            assertThat(jdbcValueIn("SELECT status FROM payments WHERE order_id = ?", key))
                    .as("заказ %s: платёж COMPLETED (деньги оплачены один раз)", key)
                    .isEqualTo("COMPLETED");
            assertThat(countRowsIn(
                            "SELECT count(*) FROM processed_order_events WHERE order_id = ?", key))
                    .as("заказ %s: ровно один eventId-маркер", key).isEqualTo(1);
        }
        Thread.sleep(2000); // время «лишним» PaymentCompleted (если были)
        Map<String, Integer> completed = countByKeys(KafkaConstants.PAYMENTS_EVENTS_TOPIC,
                keys, KafkaConstants.EVENT_PAYMENT_COMPLETED);
        completed.forEach((orderId, count) -> assertThat(count)
                .as("заказ %s: ровно один PaymentCompleted", orderId).isEqualTo(1));
        if (expectDltClean) {
            Map<String, Integer> dlt = countByKeys(KafkaConstants.ORDERS_EVENTS_DLT, keys, null);
            dlt.forEach((orderId, count) -> assertThat(count)
                    .as("заказ %s: в DLT ничего не упало", orderId).isZero());
        }
    }

    /** Сколько наших заказов уже COMPLETED (JDBC). */
    private static int completedCount(List<UUID> orderIds) {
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
            throw new AssertionError("Не удалось опросить paymentdb", e);
        }
    }

    private static Integer countRowsIn(String sql, String uuidArg) {
        Object v = jdbcValueIn(sql, uuidArg);
        return v == null ? null : ((Number) v).intValue();
    }

    private static Object jdbcValueIn(String sql, String uuidArg) {
        try (Connection c = DriverManager.getConnection(jdbcUrl("paymentdb"),
                PG.getUsername(), PG.getPassword());
             PreparedStatement ps = c.prepareStatement(sql)) {
            ps.setObject(1, UUID.fromString(uuidArg));
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getObject(1) : null;
            }
        } catch (Exception e) {
            throw new AssertionError("Не удалось опросить paymentdb", e);
        }
    }

    private static String jdbcUrl(String db) {
        return PG.getJdbcUrl().replace("/postgres", "/" + db);
    }

    /** Содержимое DLT (REST appA). */
    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> dltRecords() {
        TestRestTemplate rest = new TestRestTemplate();
        ResponseEntity<Map> resp = rest.getForEntity(
                baseUrl("A") + "/internal/dlq/" + KafkaConstants.ORDERS_EVENTS_DLT, Map.class);
        assertThat(resp.getStatusCode().value()).isEqualTo(200);
        return (List<Map<String, Object>>) resp.getBody().get("records");
    }

    private static int dltCountByKey(String key) {
        int count = 0;
        for (Map<String, Object> r : dltRecords()) {
            if (key.equals(r.get("key"))) {
                count++;
            }
        }
        return count;
    }

    private static Map<String, Object> dltRecordByKey(String key) {
        return dltRecords().stream()
                .filter(r -> key.equals(r.get("key")))
                .findFirst()
                .orElseThrow(() -> new AssertionError("Запись DLT с key " + key + " не найдена"));
    }

    private static Map<String, Object> dltRecordByEventId(String eventId) {
        return dltRecords().stream()
                .filter(r -> eventId.equals(r.get("eventId")))
                .findFirst()
                .orElseThrow(() -> new AssertionError(
                        "Запись DLT с eventId " + eventId + " не найдена"));
    }

    private static int dltCountForEventIds(List<UUID> eventIds) {
        List<String> wanted = eventIds.stream().map(UUID::toString).toList();
        int count = 0;
        for (Map<String, Object> r : dltRecords()) {
            if (wanted.contains(r.get("eventId"))) {
                count++;
            }
        }
        return count;
    }

    /**
     * Число записей в топике по key (и, опц., по заголовку x-event-type).
     * Читаем с начала «голый» consumer (своя group; 3 пустых poll = tail).
     */
    private static Map<String, Integer> countByKeys(String topic,
                                                    Collection<String> keys, String typeOrNull) {
        Map<String, Integer> counts = new HashMap<>();
        Set<String> wanted = new HashSet<>(keys);
        for (String k : wanted) {
            counts.put(k, 0);
        }
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consumerProps())) {
            consumer.subscribe(List.of(topic));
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
                    if (!wanted.contains(r.key())) {
                        continue;
                    }
                    if (typeOrNull != null
                            && !typeOrNull.equals(header(r, KafkaConstants.EVENT_TYPE_HEADER))) {
                        continue;
                    }
                    counts.merge(r.key(), 1, Integer::sum);
                }
            }
        }
        return counts;
    }

    private static Map<String, Object> consumerProps() {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "it-10-" + UUID.randomUUID());
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        return props;
    }

    private static String header(ConsumerRecord<String, String> record, String name) {
        Header h = record.headers().lastHeader(name);
        return h == null ? "" : new String(h.value(), StandardCharsets.UTF_8);
    }

    private static HttpHeaders jsonHeaders() {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        return headers;
    }
}
