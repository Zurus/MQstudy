package com.example.mq.tasks;

import com.example.mq.common.RabbitConstants;
import com.example.mq.order.OrderApplication;
import com.example.mq.tasks.test.Amqp;
import com.example.mq.tasks.test.RabbitManagement;
import com.example.mq.tasks.test.TaskContainers;
import com.example.mq.tasks.test.TestProps;
import com.example.mq.tasks.test.TestRabbitBroker;
import com.example.mq.tasks.test.Wait;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIf;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Задача 02 RabbitRouting (docs/learning-map.md).
 *
 * <p>Что проверяется НАПРЯМУЮ (без сервисных REST):
 * <ol>
 *   <li>через management API: существуют 3 exchange'а нужных типов
 *       (direct/topic/fanout) + DLX, ожидаемые очереди (в т.ч. DLQ и
 *       retry-очереди) и bindings — в т.ч. ДВА на notifications.order-events;</li>
 *   <li>рассылка: прямая AMQP-публикация в каждый exchange с routing key
 *       попадает ровно в связанные очереди и НЕ в чужие.</li>
 * </ol>
 *
 * <p>Контекст order-service поднимается для объявления топологии
 * (RabbitTopology — бёны, которые RabbitAdmin объявляет в брокере).
 */
@Disabled("Задача 02 RabbitRouting: включите после выполнения задачи 01 "
        + "(снять @Disabled, перенести @Tag(\"current\") — см. docs/learning-prompts.md)")
@Tag("task02")
@EnabledIf("com.example.mq.tasks.test.DockerCondition#isDockerAvailable")
@SpringBootTest(classes = OrderApplication.class,
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class Task02Test {

    private static final byte[] PROBE =
            ("{\"probe\":\"task02\"}").getBytes(StandardCharsets.UTF_8);

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry registry) {
        TestProps.db(registry, TaskContainers.pg("orderdb"), "orderdb");
        TestProps.rabbit(registry, TaskContainers.rabbit());
    }

    @AfterAll
    static void tearDown() {
        TaskContainers.close();
    }

    @Test
    void topology_exchangesQueuesAndBindingsDeclared() {
        RabbitManagement mgmt = mgmt();

        assertThat(mgmt.exchangeType(RabbitConstants.EXCHANGE_DIRECT))
                .as("exchange %s должен быть DIRECT (задача 02: RabbitTopology)",
                        RabbitConstants.EXCHANGE_DIRECT)
                .isEqualTo("direct");
        assertThat(mgmt.exchangeType(RabbitConstants.EXCHANGE))
                .as("exchange %s должен быть TOPIC", RabbitConstants.EXCHANGE)
                .isEqualTo("topic");
        assertThat(mgmt.exchangeType(RabbitConstants.EXCHANGE_FANOUT))
                .as("exchange %s должен быть FANOUT", RabbitConstants.EXCHANGE_FANOUT)
                .isEqualTo("fanout");
        assertThat(mgmt.exchangeType(RabbitConstants.DLX))
                .as("dead-letter exchange %s", RabbitConstants.DLX)
                .isNotNull();

        for (String queue : List.of(
                RabbitConstants.ORDER_CREATED_QUEUE,
                RabbitConstants.PAYMENT_COMPLETED_QUEUE,
                RabbitConstants.INVENTORY_QUEUE,
                RabbitConstants.NOTIFICATIONS_QUEUE,
                RabbitConstants.AUDIT_QUEUE,
                RabbitConstants.DLQ,
                RabbitConstants.ORDER_CREATED_RETRY_QUEUE,
                RabbitConstants.PAYMENT_COMPLETED_RETRY_QUEUE)) {
            assertThat(mgmt.queueExists(queue))
                    .as("очередь %s должна быть объявлена", queue)
                    .isTrue();
        }

        assertThat(mgmt.bindingKeys(RabbitConstants.EXCHANGE_DIRECT,
                RabbitConstants.ORDER_CREATED_QUEUE))
                .as("binding direct->payments.order-created (order.created)")
                .contains(RabbitConstants.ORDER_CREATED_ROUTING_KEY);
        assertThat(mgmt.bindingKeys(RabbitConstants.EXCHANGE,
                RabbitConstants.INVENTORY_QUEUE))
                .as("binding topic->inventory.order-created (order.created)")
                .contains(RabbitConstants.ORDER_CREATED_ROUTING_KEY);
        assertThat(mgmt.bindingKeys(RabbitConstants.EXCHANGE,
                RabbitConstants.NOTIFICATIONS_QUEUE))
                .as("ДВА binding'а на notifications.order-events: "
                        + "order.created и order.paid (получается ["
                        + mgmt.bindingKeys(RabbitConstants.EXCHANGE,
                        RabbitConstants.NOTIFICATIONS_QUEUE) + "])")
                .contains(RabbitConstants.ORDER_CREATED_ROUTING_KEY,
                        RabbitConstants.ORDER_PAID_ROUTING_KEY);
        assertThat(mgmt.bindingKeys(RabbitConstants.EXCHANGE_FANOUT,
                RabbitConstants.AUDIT_QUEUE))
                .as("binding fanout->audit.events (1 binding)")
                .hasSize(1);
    }

    @Test
    void routing_landsInBoundQueuesOnly() {
        RabbitManagement mgmt = mgmt();
        RabbitTemplate rabbit = Amqp.template(TaskContainers.rabbit());

        int pay0 = mgmt.messages(RabbitConstants.ORDER_CREATED_QUEUE);
        int payc0 = mgmt.messages(RabbitConstants.PAYMENT_COMPLETED_QUEUE);
        int inv0 = mgmt.messages(RabbitConstants.INVENTORY_QUEUE);
        int not0 = mgmt.messages(RabbitConstants.NOTIFICATIONS_QUEUE);
        int aud0 = mgmt.messages(RabbitConstants.AUDIT_QUEUE);

        // 1) DIRECT [order.created] -> только payments.order-created
        publish(rabbit, RabbitConstants.EXCHANGE_DIRECT,
                RabbitConstants.ORDER_CREATED_ROUTING_KEY);
        awaitDepth(mgmt, RabbitConstants.ORDER_CREATED_QUEUE, pay0 + 1);
        assertThat(mgmt.messages(RabbitConstants.PAYMENT_COMPLETED_QUEUE))
                .as("direct [order.created] НЕ в orders.payment-completed").isEqualTo(payc0);
        assertThat(mgmt.messages(RabbitConstants.INVENTORY_QUEUE))
                .as("direct [order.created] НЕ в inventory.order-created").isEqualTo(inv0);
        assertThat(mgmt.messages(RabbitConstants.NOTIFICATIONS_QUEUE))
                .as("direct [order.created] НЕ в notifications.order-events").isEqualTo(not0);
        assertThat(mgmt.messages(RabbitConstants.AUDIT_QUEUE))
                .as("direct [order.created] НЕ в audit.events").isEqualTo(aud0);

        // 2) TOPIC [order.created] -> inventory + notifications, и только они
        publish(rabbit, RabbitConstants.EXCHANGE,
                RabbitConstants.ORDER_CREATED_ROUTING_KEY);
        awaitDepth(mgmt, RabbitConstants.INVENTORY_QUEUE, inv0 + 1);
        awaitDepth(mgmt, RabbitConstants.NOTIFICATIONS_QUEUE, not0 + 1);
        assertThat(mgmt.messages(RabbitConstants.ORDER_CREATED_QUEUE))
                .as("topic [order.created] НЕ в payments.order-created")
                .isEqualTo(pay0 + 1);
        assertThat(mgmt.messages(RabbitConstants.AUDIT_QUEUE))
                .as("topic [order.created] НЕ в audit.events").isEqualTo(aud0);

        // 3) FANOUT (routing key не важен) -> только audit
        publish(rabbit, RabbitConstants.EXCHANGE_FANOUT, "whatever");
        awaitDepth(mgmt, RabbitConstants.AUDIT_QUEUE, aud0 + 1);
        assertThat(mgmt.messages(RabbitConstants.ORDER_CREATED_QUEUE))
                .as("fanout НЕ в payments.order-created").isEqualTo(pay0 + 1);
        assertThat(mgmt.messages(RabbitConstants.NOTIFICATIONS_QUEUE))
                .as("fanout НЕ в notifications.order-events").isEqualTo(not0 + 1);

        // 4) TOPIC [order.paid] -> только notifications (topic-фильтр:
        //    inventory связан с order.created, а не с order.paid)
        publish(rabbit, RabbitConstants.EXCHANGE, RabbitConstants.ORDER_PAID_ROUTING_KEY);
        awaitDepth(mgmt, RabbitConstants.NOTIFICATIONS_QUEUE, not0 + 2);
        assertThat(mgmt.messages(RabbitConstants.INVENTORY_QUEUE))
                .as("topic [order.paid] НЕ в inventory.order-created (фильтр по routing key)")
                .isEqualTo(inv0 + 1);

        // 5) TOPIC [unknown] -> никуда: даём брокеру время на маршрутизацию
        //    и проверяем, что ни одна очередь НЕ выросла
        int audBefore = mgmt.messages(RabbitConstants.AUDIT_QUEUE);
        publish(rabbit, RabbitConstants.EXCHANGE, "unknown.key");
        try {
            Thread.sleep(1000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        assertThat(mgmt.messages(RabbitConstants.NOTIFICATIONS_QUEUE))
                .as("topic [unknown.key] ни в одну очередь (notifications)")
                .isEqualTo(not0 + 2);
        assertThat(mgmt.messages(RabbitConstants.INVENTORY_QUEUE))
                .as("topic [unknown.key] ни в одну очередь (inventory)")
                .isEqualTo(inv0 + 1);
        assertThat(mgmt.messages(RabbitConstants.AUDIT_QUEUE))
                .as("topic [unknown.key] ни в одну очередь (audit)")
                .isEqualTo(audBefore);
        assertThat(mgmt.messages(RabbitConstants.ORDER_CREATED_QUEUE))
                .as("topic [unknown.key] ни в одну очередь (payments)")
                .isEqualTo(pay0 + 1);
    }

    private static void publish(RabbitTemplate rabbit, String exchange, String routingKey) {
        Amqp.publishJson(rabbit, exchange, routingKey, PROBE, null, false);
    }

    private static void awaitDepth(RabbitManagement mgmt, String queue, int expected) {
        Wait.untilTrue(Duration.ofSeconds(5), Duration.ofMillis(100),
                () -> mgmt.messages(queue) == expected,
                "в очереди " + queue + " ожидается " + expected + " сообщение(й)");
    }

    private static RabbitManagement mgmt() {
        TestRabbitBroker broker = TaskContainers.rabbit();
        return new RabbitManagement(broker);
    }
}
