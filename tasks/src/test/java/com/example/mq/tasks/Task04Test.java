package com.example.mq.tasks;

import com.example.mq.common.RabbitConstants;
import com.example.mq.payment.PaymentApplication;
import com.example.mq.tasks.test.Amqp;
import com.example.mq.tasks.test.RabbitManagement;
import com.example.mq.tasks.test.ServiceApps;
import com.example.mq.tasks.test.Sql;
import com.example.mq.tasks.test.TaskContainers;
import com.example.mq.tasks.test.TaskEvents;
import com.example.mq.tasks.test.TestPostgres;
import com.example.mq.tasks.test.TestProps;
import com.example.mq.tasks.test.TestRabbitBroker;
import com.example.mq.tasks.test.Wait;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.junit.jupiter.api.condition.EnabledIf;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.context.ConfigurableApplicationContext;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Задача 04 RabbitManualAck (docs/learning-map.md).
 *
 * <p>Что проверяется НАПРЯМУЮ (management API + SQL; сообщения «кидаются»
 * в очередь прямым AMQP-клиентом, мимо order-service):
 * <ol>
 *   <li>(a) transient-сбой (simulator fail-all) → сообщение НЕ ack'нуто
 *       → redelivery виден (delivery_count растёт); после снятия сбоя
 *       платёж COMPLETED ровно один раз;</li>
 *   <li>(b) «крах» в полёте: брокер падает ДО ack → сообщение возвращается
 *       в ready (unacked → 0) и доставляется после восстановления: без
 *       потери, без преждевременного ack.</li>
 * </ol>
 *
 * <p>Без @SpringBootTest: контекст payment-service управляется тестом
 * (ServiceApps), потому что сценарий (b) роняет брокер в середине
 * обработки (consumer остаётся жив и переподключается).
 */
@Disabled("Задача 04 RabbitManualAck: включите после выполнения задач 01-03 "
        + "(снять @Disabled, перенести @Tag(\"current\") — см. docs/learning-prompts.md)")
@Tag("task04")
@EnabledIf("com.example.mq.tasks.test.DockerCondition#isDockerAvailable")
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class Task04Test {

    private static final ServiceApps APPS = new ServiceApps();

    @AfterAll
    static void tearDown() {
        APPS.close();
        TaskContainers.close();
    }

    @Test
    @Order(1)
    void transientFailure_messageRedelivered_thenProcessedExactlyOnce() {
        TestPostgres pg = TaskContainers.pg("paymentdb");
        TestRabbitBroker rb = TaskContainers.rabbit();
        ConfigurableApplicationContext pay =
                APPS.start(PaymentApplication.class,
                        TestProps.dbAndRabbitArgs(pg, "paymentdb", rb));
        try {
            TestRestTemplate rest = new TestRestTemplate();
            String base = ServiceApps.baseUrl(pay);
            RabbitManagement mgmt = new RabbitManagement(rb);
            RabbitTemplate rabbit = Amqp.template(rb);

            // transient-сбой: шлюз «лежит» (TransientException)
            rest.postForEntity(base + "/internal/simulator/fail-all", null, Void.class);

            UUID orderId = UUID.randomUUID();
            publishOrderCreated(rabbit, orderId);

            // (a) сообщение НЕ ack'нуто -> requeue -> redelivery виден
            Wait.untilTrue(Duration.ofSeconds(15), Duration.ofMillis(250),
                    () -> mgmt.deliveryCount(RabbitConstants.ORDER_CREATED_QUEUE) >= 2,
                    "delivery_count не вырос до 2: при сбое сообщение должно "
                            + "возвращаться в очередь (не ack'нуто) и "
                            + "доставляться повторно (задача 04: manual ack + "
                            + "nack/requeue при сбое). Если в логах payment "
                            + "«задача 01» — listener ещё заглушка");

            // снимаем сбой -> обработано ровно один раз
            rest.delete(base + "/internal/simulator/fail-all");
            Wait.untilTrue(Duration.ofSeconds(20), Duration.ofMillis(500),
                    () -> "COMPLETED".equals(paymentStatus(pg, orderId)),
                    "после снятия fail-all платёж не стал COMPLETED (SQL paymentdb)");
            assertThat(paymentCount(pg, orderId))
                    .as("платёж создан ровно один раз (без дубля от redelivery)")
                    .isEqualTo(1);
        } finally {
            pay.close();
        }
    }

    @Test
    @Order(2)
    void brokerDownWhileInFlight_messageReturnsToReady_noLossAfterRestart() {
        TestPostgres pg = TaskContainers.pg("paymentdb");
        TestRabbitBroker rb = TaskContainers.rabbit();
        ConfigurableApplicationContext pay =
                APPS.start(PaymentApplication.class,
                        TestProps.dbAndRabbitArgs(pg, "paymentdb", rb));
        try {
            TestRestTemplate rest = new TestRestTemplate();
            String base = ServiceApps.baseUrl(pay);
            RabbitManagement mgmt = new RabbitManagement(rb);
            RabbitTemplate rabbit = Amqp.template(rb);

            // (a) manual ack виден: сообщение доставлено, но НЕ ack'нуто
            rest.postForEntity(base + "/internal/simulator/slowdown?ms=15000",
                    null, Void.class);
            try {
                UUID orderId = UUID.randomUUID();
                publishOrderCreated(rabbit, orderId);
                Wait.untilTrue(Duration.ofSeconds(10), Duration.ofMillis(250),
                        () -> mgmt.unacked(RabbitConstants.ORDER_CREATED_QUEUE) >= 1,
                        "in-flight (unacked) не появился: при manual ack сообщение "
                                + "доставляется consumer'у и остаётся неподтверждённым "
                                + "до конца обработки (при auto-ack unacked ≈ 0)");

                // (b) «крах» в полёте: брокер падает ДО ack — broker сам
                // возвращает in-flight сообщение в ready (без потери)
                Amqp.stopBroker(rb);
                Wait.untilTrue(Duration.ofSeconds(20), Duration.ofMillis(500),
                        () -> mgmt.messages(RabbitConstants.ORDER_CREATED_QUEUE) == 1
                                && mgmt.unacked(RabbitConstants.ORDER_CREATED_QUEUE) == 0,
                        "после падения брокера in-flight сообщение должно "
                                + "вернуться в ready (messages=1, unacked=0); "
                                + "было: messages="
                                + mgmt.messages(RabbitConstants.ORDER_CREATED_QUEUE)
                                + ", unacked="
                                + mgmt.unacked(RabbitConstants.ORDER_CREATED_QUEUE));

                // (c) восстановление: consumer'ы переподключаются, сообщение
                // доставляется повторно — без потери
                Amqp.startBroker(rb);
                Wait.untilTrue(Duration.ofSeconds(30), Duration.ofMillis(500),
                        () -> "COMPLETED".equals(paymentStatus(pg, orderId)),
                        "после восстановления брокера платёж не стал COMPLETED: "
                                + "сообщение должно быть доставлено повторно");
                assertThat(mgmt.messages(RabbitConstants.ORDER_CREATED_QUEUE))
                        .as("очередь опустела после обработки")
                        .isZero();
                assertThat(paymentCount(pg, orderId))
                        .as("платёж ровно один (redelivery не создал дубль)")
                        .isEqualTo(1);
            } finally {
                Amqp.startBroker(rb); // страховка: брокер к следующему тесту жив
            }
        } finally {
            pay.close();
        }
    }

    private static void publishOrderCreated(RabbitTemplate rabbit, UUID orderId) {
        Amqp.publishJson(rabbit, "", RabbitConstants.ORDER_CREATED_QUEUE,
                TaskEvents.orderCreatedJson(orderId, "t04-customer",
                        new BigDecimal("10.00"), UUID.randomUUID().toString()),
                TaskEvents.orderCreatedHeaders(), true);
    }

    private static String paymentStatus(TestPostgres pg, UUID orderId) {
        return (String) Sql.one(pg.jdbcUrl(), pg.username(), pg.password(),
                "SELECT status FROM payments WHERE order_id = ?", orderId);
    }

    private static int paymentCount(TestPostgres pg, UUID orderId) {
        return Sql.count(pg.jdbcUrl(), pg.username(), pg.password(),
                "SELECT count(*) FROM payments WHERE order_id = ?", orderId);
    }
}
