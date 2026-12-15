package com.example.mq.tasks;

import com.example.mq.common.RabbitConstants;
import com.example.mq.order.OrderApplication;
import com.example.mq.tasks.test.Amqp;
import com.example.mq.tasks.test.Sql;
import com.example.mq.tasks.test.TaskContainers;
import com.example.mq.tasks.test.TestPostgres;
import com.example.mq.tasks.test.TestProps;
import com.example.mq.tasks.test.TestRabbitBroker;
import com.example.mq.tasks.test.Wait;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIf;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import com.rabbitmq.client.GetResponse;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.ResponseEntity;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Задача 01 RabbitFirstMessage (docs/learning-map.md).
 *
 * <p>Что проверяется НАПРЯМУЮ (REST — только как вход):
 * <ol>
 *   <li>POST /api/orders → 201, статус CREATED;</li>
 *   <li>сообщение OrderCreated (JSON с orderId/customerId) присутствует в
 *       очереди {@code payments.order-created} — чтение прямым
 *       AMQP-клиентом (basicGet), не через REST;</li>
 *   <li>заказ в БД со статусом CREATED (SQL, не REST).</li>
 * </ol>
 *
 * <p>Против текущих заглушек тест красный: POST → 500, а в detail —
 * наводящий текст заглушки («задача 01: ...»).
 */
@Tag("task01")
@Tag("current")
@EnabledIf("com.example.mq.tasks.test.DockerCondition#isDockerAvailable")
@SpringBootTest(classes = OrderApplication.class,
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class Task01Test {

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry registry) {
        TestProps.db(registry, TaskContainers.pg("orderdb"), "orderdb");
        TestProps.rabbit(registry, TaskContainers.rabbit());
    }

    @Autowired
    private TestRestTemplate rest;

    @AfterAll
    static void tearDown() {
        TaskContainers.close();
    }

    @Test
    void createOrder_orderCreatedInPaymentQueue_orderCreatedInDb() {
        // Вход: REST (единственное допустимое место REST)
        ResponseEntity<Map> created = rest.postForEntity("/api/orders",
                orderRequest("t01-customer", new BigDecimal("42.00")), Map.class);
        assertThat(created.getStatusCode().value())
                .as("POST /api/orders должен вернуть 201 (тело ответа: %s). "
                        + "Если detail говорит «задача 01» — реализуйте публикацию "
                        + "OrderCreated: ConfirmingPublisher (простой publish) + "
                        + "RabbitOrderEventPublisher + очередь payments.order-created",
                        created.getBody())
                .isEqualTo(201);
        assertThat(created.getBody()).isNotNull();
        String orderId = String.valueOf(created.getBody().get("id"));
        assertThat(created.getBody().get("status"))
                .as("статус в ответе 201 (тело: %s)", created.getBody())
                .isEqualTo("CREATED");

        // НАПРЯМУЮ: сообщение в платежной очереди (AMQP-клиент, не REST)
        TestRabbitBroker rabbitBroker = TaskContainers.rabbit();
        RabbitTemplate rabbit = Amqp.template(rabbitBroker);
        Wait.untilTrue(Duration.ofSeconds(15), Duration.ofMillis(250),
                () -> Amqp.depth(rabbit, RabbitConstants.ORDER_CREATED_QUEUE) >= 1,
                "OrderCreated не появился в очереди "
                        + RabbitConstants.ORDER_CREATED_QUEUE + ": проверьте, "
                        + "что exchange/очередь/binding объявлены (RabbitTopology) "
                        + "и publisher шлёт именно туда (routing key order.created)");

        GetResponse message = Amqp.receive(rabbit, RabbitConstants.ORDER_CREATED_QUEUE);
        assertThat(message)
                .as("сообщение OrderCreated в очереди %s", RabbitConstants.ORDER_CREATED_QUEUE)
                .isNotNull();
        String json = new String(message.getBody(), StandardCharsets.UTF_8);
        assertThat(json)
                .as("тело OrderCreated (JSON с orderId и customerId): %s", json)
                .contains(orderId)
                .contains("t01-customer");

        // НАПРЯМУЮ: заказ в БД (SQL, не REST)
        TestPostgres pg = TaskContainers.pg("orderdb");
        Object status = Sql.one(pg.jdbcUrl(), pg.username(), pg.password(),
                "SELECT status FROM orders WHERE id = ?", UUID.fromString(orderId));
        assertThat(status)
                .as("статус заказа в БД (ожидается CREATED)")
                .isEqualTo("CREATED");
    }

    private static Map<String, Object> orderRequest(String customerId, BigDecimal amount) {
        return Map.of("customerId", customerId, "amount", amount,
                "productId", "product-1", "quantity", 1);
    }
}
