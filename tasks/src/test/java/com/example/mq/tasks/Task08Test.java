package com.example.mq.tasks;

import com.example.mq.order.OrderApplication;
import com.example.mq.tasks.test.Amqp;
import com.example.mq.tasks.test.RabbitManagement;
import com.example.mq.tasks.test.Sql;
import com.example.mq.tasks.test.TaskContainers;
import com.example.mq.tasks.test.TestPostgres;
import com.example.mq.tasks.test.TestProps;
import com.example.mq.tasks.test.TestRabbitBroker;
import com.example.mq.tasks.test.Wait;
import com.rabbitmq.client.GetResponse;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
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
import org.springframework.http.ResponseEntity;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Задача 08 RabbitPublisherConfirms (docs/learning-map.md).
 *
 * <p>Две фазы (методы в порядке @Order):
 * <ol>
 *   <li><b>sanity</b>: брокер жив → POST /api/orders = 201 + OrderCreated
 *       в payments.order-created (AMQP-проверка);</li>
 *   <li><b>broker down</b> (rabbitmqctl stop_app — контейнер и mapped-порты
 *       сохранены, AMQP-соединения ложатся) → POST /api/orders = 500,
 *       «потерянного» заказа в БД нет (SQL); после start_app всё снова 201.</li>
 * </ol>
 *
 * <p>Суть: publisher обязан использовать confirm'ы и не создавать заказ,
 * если событие не доставлено. (Ученическая постановка по образцу
 * PublisherFailureIntegrationTest — там задача 08 «заглушка».)
 */
@Disabled("Задача 08 RabbitPublisherConfirms: включите после выполнения задач 01-07 "
        + "(снять @Disabled, перенести @Tag(\"current\") — см. docs/learning-prompts.md)")
@Tag("task08")
@EnabledIf("com.example.mq.tasks.test.DockerCondition#isDockerAvailable")
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
@SpringBootTest(classes = OrderApplication.class,
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class Task08Test {

    private static final String CUSTOMER = "t08-customer";

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry registry) {
        TestProps.db(registry, TaskContainers.pg("orderdb"), "orderdb");
        TestProps.rabbit(registry, TaskContainers.rabbit());
    }

    @Autowired
    private TestRestTemplate rest;

    @BeforeAll
    static void ensureBrokerUp() {
        // страховка: если предыдущий прогон упал с broker'ом в down-состоянии
        Amqp.startBroker(TaskContainers.rabbit());
    }

    @AfterAll
    static void tearDown() {
        TaskContainers.close();
    }

    @Test
    @Order(1)
    void brokerUp_createOrderWorks() {
        TestRabbitBroker rb = TaskContainers.rabbit();
        RabbitManagement mgmt = new RabbitManagement(rb);
        RabbitTemplate rabbit = Amqp.template(rb);

        ResponseEntity<Map> created = rest.postForEntity("/api/orders",
                orderRequest(CUSTOMER, new BigDecimal("20.00")), Map.class);
        assertThat(created.getStatusCode().value())
                .as("sanity: брокер жив, POST /api/orders должен вернуть 201 (тело: %s)",
                        created.getBody())
                .isEqualTo(201);
        String orderId = String.valueOf(created.getBody().get("id"));

        Wait.untilTrue(Duration.ofSeconds(15), Duration.ofMillis(250),
                () -> Amqp.depth(rabbit, "payments.order-created") >= 1,
                "OrderCreated не появился в payments.order-created "
                        + "(publisher — задача 01)");
        GetResponse message = Amqp.receive(rabbit, "payments.order-created");
        assertThat(String.valueOf(message.getBody()))
                .as("OrderCreated в очереди (orderId в JSON)")
                .contains(orderId);

        // очередь пуста к моменту падения брокера
        Wait.untilTrue(Duration.ofSeconds(5), Duration.ofMillis(200),
                () -> mgmt.messages("payments.order-created") == 0,
                "платёжная очередь не опустела до падения брокера");
    }

    @Test
    @Order(2)
    void brokerDown_createOrderFails_noOrderInDb_brokerRestored() {
        TestPostgres pg = TaskContainers.pg("orderdb");
        TestRabbitBroker rb = TaskContainers.rabbit();
        int ordersBefore = orderCount(pg);

        // фаза 2: брокер падает ВНУТРИ контейнера (порты те же)
        Amqp.stopBroker(rb);
        try {
            ResponseEntity<Map> created = rest.postForEntity("/api/orders",
                    orderRequest(CUSTOMER, new BigDecimal("20.00")), Map.class);
            int code = created.getStatusCode().value();
            String body = String.valueOf(created.getBody());

            // (1) 500: публикация не подтверждена (confirm-таймаут),
            //     а не fire-and-forget 201
            assertThat(code)
                    .as("брокер упал: POST /api/orders должен вернуть 500 "
                            + "(publisher не дождался confirm — событие не доставлено). "
                            + "Было: %s, тело: %s", code, body)
                    .isEqualTo(500);

            // (2) «потерянного» заказа в БД нет (SQL)
            assertThat(orderCount(pg))
                    .as("заказ НЕ должен сохраняться, если событие не доставлено "
                            + "(было %s заказов, после 500: %s)", ordersBefore, orderCount(pg))
                    .isEqualTo(ordersBefore);
        } finally {
            Amqp.startBroker(rb);
        }

        // (4) восстановление: снова 201 и событие в очереди
        ResponseEntity<Map> recovered = rest.postForEntity("/api/orders",
                orderRequest(CUSTOMER, new BigDecimal("20.00")), Map.class);
        assertThat(recovered.getStatusCode().value())
                .as("после восстановления брокера POST /api/orders снова 201 (тело: %s)",
                        recovered.getBody())
                .isEqualTo(201);
        Wait.untilTrue(Duration.ofSeconds(15), Duration.ofMillis(250),
                () -> Amqp.depth(Amqp.template(rb), "payments.order-created") >= 1,
                "после восстановления OrderCreated должен снова попадать "
                        + "в очередь");
        assertThat(orderCount(pg)).isEqualTo(ordersBefore + 1);
    }

    private static int orderCount(TestPostgres pg) {
        return Sql.count(pg.jdbcUrl(), pg.username(), pg.password(),
                "SELECT count(*) FROM orders WHERE customer_id = ?", CUSTOMER);
    }

    private static Map<String, Object> orderRequest(String customerId, BigDecimal amount) {
        return Map.of("customerId", customerId, "amount", amount,
                "productId", "product-1", "quantity", 1);
    }
}
