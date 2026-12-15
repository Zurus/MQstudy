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
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIf;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.boot.test.web.client.TestRestTemplate;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Задача 05 RabbitPrefetch (docs/learning-map.md).
 *
 * <p>Что проверяется НАПРЯМУЮ (management API + SQL; сообщения «кидаются»
 * прямым AMQP-клиентом):
 * <ul>
 *   <li>prefetch=2 (тестовое свойство, concurrency=1 — в полёте у одного
 *       consumer'а) + медленный consumer (slowdown 400 мс) + 10 сообщений
 *       → messages_unacknowledged ≤ 2 (backpressure: брокер не даёт
 *       consumer'у «всего сразу»);</li>
 *   <li>после догона: unacked = 0, очередь пуста, в БД ровно 10 платежей
 *       (потерь нет).</li>
 * </ul>
 */
@Disabled("Задача 05 RabbitPrefetch: включите после выполнения задач 01-04 "
        + "(снять @Disabled, перенести @Tag(\"current\") — см. docs/learning-prompts.md)")
@Tag("task05")
@EnabledIf("com.example.mq.tasks.test.DockerCondition#isDockerAvailable")
@SpringBootTest(classes = PaymentApplication.class,
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class Task05Test {

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry registry) {
        TestProps.db(registry, TaskContainers.pg("paymentdb"), "paymentdb");
        TestProps.rabbit(registry, TaskContainers.rabbit());
        // ТЕСТОВЫЕ свойства (суть задачи — увидеть в полёте ≤ prefetch):
        // один consumer, у него не более 2 неподтверждённых сообщения.
        registry.add("spring.rabbitmq.listener.simple.prefetch", () -> "2");
        registry.add("spring.rabbitmq.listener.simple.concurrency", () -> "1");
        registry.add("spring.rabbitmq.listener.simple.max-concurrency", () -> "1");
    }

    @Autowired
    private TestRestTemplate rest;

    @AfterAll
    static void tearDown() {
        TaskContainers.close();
    }

    @Test
    void prefetchLimitsInFlight_noLoss() {
        TestPostgres pg = TaskContainers.pg("paymentdb");
        TestRabbitBroker rb = TaskContainers.rabbit();
        RabbitManagement mgmt = new RabbitManagement(rb);
        RabbitTemplate rabbit = Amqp.template(rb);
        String queue = RabbitConstants.ORDER_CREATED_QUEUE;

        // медленный consumer: каждое сообщение обрабатывается 400 мс
        rest.postForEntity("/internal/simulator/slowdown?ms=400", null, Void.class);
        List<UUID> orderIds = new ArrayList<>();
        try {
            for (int i = 0; i < 10; i++) {
                UUID orderId = UUID.randomUUID();
                orderIds.add(orderId);
                Amqp.publishJson(rabbit, "", queue,
                        TaskEvents.orderCreatedJson(orderId, "t05-customer",
                                new BigDecimal("5.00"), UUID.randomUUID().toString()),
                        TaskEvents.orderCreatedHeaders(), true);
            }

            AtomicInteger maxUnacked = new AtomicInteger();
            Object[] ids = orderIds.toArray();
            Wait.untilTrue(Duration.ofSeconds(120), Duration.ofMillis(100),
                    () -> {
                        maxUnacked.accumulateAndGet(mgmt.unacked(queue), Math::max);
                        return paymentCount(pg, ids) == 10;
                    },
                    "10 платежей так и не появились в БД (SQL paymentdb); "
                            + "consumer: в полёте unacked=" + maxUnacked.get());

            // backpressure: in-flight никогда не превышал prefetch=2
            assertThat(maxUnacked.get())
                    .as("messages_unacknowledged не должен превышать prefetch=2 "
                            + "(и должен быть ≥1 — сообщения реально были в полёте): "
                            + "проверьте spring.rabbitmq.listener.simple.prefetch "
                            + "и manual ack (конфиг payment-service, задача 04)")
                    .isBetween(1, 2);
        } finally {
            rest.delete("/internal/simulator/slowdown");
        }

        // догон завершён: в полёте 0, очередь пуста
        Wait.untilTrue(Duration.ofSeconds(15), Duration.ofMillis(250),
                () -> mgmt.unacked(queue) == 0 && mgmt.messages(queue) == 0,
                "после снятия slowdown не всё догнано: в очереди остались "
                        + "ready=" + mgmt.messages(queue)
                        + ", in-flight=" + mgmt.unacked(queue));
        assertThat(paymentCount(pg, orderIds.toArray()))
                .as("потерь нет: в БД ровно 10 платежей")
                .isEqualTo(10);
    }

    private int paymentCount(TestPostgres pg, Object[] orderIds) {
        return Sql.count(pg.jdbcUrl(), pg.username(), pg.password(),
                "SELECT count(*) FROM payments WHERE order_id " + Sql.inClause(orderIds.length),
                orderIds);
    }
}
