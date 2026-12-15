package com.example.mq.tasks;

import com.example.mq.common.RabbitConstants;
import com.example.mq.payment.PaymentApplication;
import com.example.mq.tasks.test.Amqp;
import com.example.mq.tasks.test.RabbitManagement;
import com.example.mq.tasks.test.Sql;
import com.example.mq.tasks.test.TaskContainers;
import com.example.mq.tasks.test.TaskEvents;
import com.example.mq.tasks.test.TestPostgres;
import com.example.mq.tasks.test.TestProps;
import com.example.mq.tasks.test.TestRabbitBroker;
import com.example.mq.tasks.test.Wait;
import com.rabbitmq.client.GetResponse;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.junit.jupiter.api.condition.EnabledIf;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.boot.test.web.client.TestRestTemplate;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Задача 07 RabbitDlq (docs/learning-map.md).
 *
 * <p>Что проверяется НАПРЯМУЮ (management API + AMQP + SQL; сообщения
 * «кидаются» прямым AMQP-клиентом):
 * <ul>
 *   <li>decline-all (NON-RETRYABLE сбой) → сообщение уходит в orders.dlq
 *       с x-death (причина rejected, очередь, exchange/routing key,
 *       количество попыток); исходная очередь пуста;</li>
 *   <li>последующие нормальные сообщения обрабатываются — очередь не
 *       «заблокирована» отравленным сообщением.</li>
 * </ul>
 *
 * <p>DLQ-очередь на время чтения ПАУЗЕНА (pause через management API) —
 * чтобы её детерминированно прочитать basicGet'ом, независимо от того,
 * кто в системе её consumer'ит.
 */
@Disabled("Задача 07 RabbitDlq: включите после выполнения задач 01-06 "
        + "(снять @Disabled, перенести @Tag(\"current\") — см. docs/learning-prompts.md)")
@Tag("task07")
@EnabledIf("com.example.mq.tasks.test.DockerCondition#isDockerAvailable")
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
@SpringBootTest(classes = PaymentApplication.class,
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class Task07Test {

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry registry) {
        TestProps.db(registry, TaskContainers.pg("paymentdb"), "paymentdb");
        TestProps.rabbit(registry, TaskContainers.rabbit());
    }

    @Autowired
    private TestRestTemplate rest;

    @AfterAll
    static void tearDown() {
        TaskContainers.close();
    }

    @Test
    @Order(1)
    void nonRetryableFailure_messageGoesToDlqWithXDeath() {
        TestPostgres pg = TaskContainers.pg("paymentdb");
        TestRabbitBroker rb = TaskContainers.rabbit();
        RabbitManagement mgmt = new RabbitManagement(rb);
        RabbitTemplate rabbit = Amqp.template(rb);
        String queue = RabbitConstants.ORDER_CREATED_QUEUE;

        assertThat(mgmt.queueExists(RabbitConstants.DLQ))
                .as("DLQ %s должна быть объявлена (задача 06/07: DLX "
                        + RabbitConstants.DLX + " + dead-letter-аргументы очереди "
                        + queue + " + binding на DLQ)", RabbitConstants.DLQ)
                .isTrue();
        mgmt.pause(RabbitConstants.DLQ); // детерминированное чтение basicGet'ом

        try {
            // non-retryable сбой: шлюз ОТКЛАНИВАЕТ (NonRetryableException)
            rest.postForEntity("/internal/simulator/decline-all", null, Void.class);

            UUID orderId = UUID.randomUUID();
            publishOrderCreated(rabbit, orderId);

            // сообщение в DLQ, исходная очередь пуста
            Wait.untilTrue(Duration.ofSeconds(15), Duration.ofMillis(250),
                    () -> mgmt.messages(RabbitConstants.DLQ) >= 1,
                    "non-retryable сбой (decline-all) должен отправить "
                            + "сообщение в orders.dlq (nack requeue=false → DLX). "
                            + "Если сообщение крутится в " + queue + " — это retry "
                            + "вместо DLT (decline — не transient)");
            Wait.untilTrue(Duration.ofSeconds(5), Duration.ofMillis(200),
                    () -> mgmt.messages(queue) == 0,
                    "исходная очередь " + queue + " должна быть пуста");

            // x-death на сообщении в DLQ
            GetResponse dead = Amqp.receive(rabbit, RabbitConstants.DLQ);
            assertThat(dead)
                    .as("сообщение в %s", RabbitConstants.DLQ)
                    .isNotNull();
            assertThat(new String(dead.getBody(), StandardCharsets.UTF_8))
                    .as("тело сообщения в DLQ — исходный OrderCreated")
                    .contains(orderId.toString());

            Object xDeath = dead.getProps().getHeaders().get("x-death");
            assertThat(xDeath)
                    .as("заголовок x-death на сообщении в DLQ "
                            + "(задача 07: dead-letter'ing через DLX)")
                    .isNotNull();
            @SuppressWarnings("unchecked")
            List<Map<String, Object>> deaths = (List<Map<String, Object>>) xDeath;
            assertThat(deaths).isNotEmpty();
            Map<String, Object> d = deaths.get(0);
            assertThat(d.get("reason")).isEqualTo("rejected");
            assertThat(d.get("queue")).isEqualTo(queue);
            assertThat(d.get("count")).isEqualTo(1); // один nack, retry'ов не было
            assertThat(d.get("exchange")).isEqualTo(RabbitConstants.DLX);
            assertThat(d.get("routing-key")).isEqualTo(RabbitConstants.ORDER_CREATED_DLQ_ROUTING_KEY);

            // платёж не создан COMPLETED (отклонён) — не должно быть «успеха»
            assertThat(paymentStatus(pg, orderId)).isNotEqualTo("COMPLETED");
        } finally {
            rest.delete("/internal/simulator/decline-all");
            mgmt.resume(RabbitConstants.DLQ);
        }
    }

    @Test
    @Order(2)
    void nextNormalMessage_processed() {
        TestPostgres pg = TaskContainers.pg("paymentdb");
        TestRabbitBroker rb = TaskContainers.rabbit();
        RabbitManagement mgmt = new RabbitManagement(rb);
        RabbitTemplate rabbit = Amqp.template(rb);
        String queue = RabbitConstants.ORDER_CREATED_QUEUE;

        UUID orderId = UUID.randomUUID();
        publishOrderCreated(rabbit, orderId);

        Wait.untilTrue(Duration.ofSeconds(20), Duration.ofMillis(500),
                () -> "COMPLETED".equals(paymentStatus(pg, orderId)),
                "нормальное сообщение после отравленного не обработано: "
                        + "очередь не должна быть заблокирована");
        assertThat(paymentCount(pg, orderId)).isEqualTo(1);
        assertThat(mgmt.messages(queue)).isZero();
    }

    private static void publishOrderCreated(RabbitTemplate rabbit, UUID orderId) {
        Amqp.publishJson(rabbit, "", RabbitConstants.ORDER_CREATED_QUEUE,
                TaskEvents.orderCreatedJson(orderId, "t07-customer",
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
