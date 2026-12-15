package com.example.mq.tasks;

import com.example.mq.common.RabbitConstants;
import com.example.mq.payment.PaymentApplication;
import com.example.mq.tasks.test.Amqp;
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
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Задача 09 RabbitIdempotency (docs/learning-map.md).
 *
 * <p>Что проверяется НАПРЯМУЮ (SQL; дубликаты «кидаются» прямым AMQP-клиентом
 * в очередь, мимо order-service):
 * <ul>
 *   <li>одно OrderCreated + ДВА его дубликата (3 delivery'я одного
 *       события) → ровно 1 платёж, статус COMPLETED; processed_order_events
 *       — 1 строка; очередь пуста (дубликаты не уходят в retry/DLQ —
 *       они «поглощаются» идемпотентностью, а не считаются сбоями);</li>
 *   <li>второй, другой заказ → 2-й платёж (маркерные записи не ломают
 *       нормальный поток).</li>
 * </ul>
 *
 * <p>Реализация студента (задача 09): таблица processed_order_events
 * (уже в миграции payment V2) + INSERT ... ON CONFLICT DO NOTHING в одной
 * транзакции с обработкой.
 */
@Disabled("Задача 09 RabbitIdempotency: включите после выполнения задач 01-08 "
        + "(снять @Disabled, перенести @Tag(\"current\") — см. docs/learning-prompts.md)")
@Tag("task09")
@EnabledIf("com.example.mq.tasks.test.DockerCondition#isDockerAvailable")
@SpringBootTest(classes = PaymentApplication.class,
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class Task09Test {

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
    void duplicatedOrderCreated_singlePayment_markersWork() {
        TestPostgres pg = TaskContainers.pg("paymentdb");
        TestRabbitBroker rb = TaskContainers.rabbit();
        RabbitTemplate rabbit = Amqp.template(rb);
        String queue = RabbitConstants.ORDER_CREATED_QUEUE;

        UUID orderId = UUID.randomUUID();
        String correlationId = UUID.randomUUID().toString();

        // 3 delivery'я ОДНОГО события: то же тело (тот же eventId в JSON),
        // те же заголовки — как при повторной доставке брокером
        byte[] body = TaskEvents.orderCreatedJson(orderId, "t09-customer",
                new BigDecimal("15.00"), correlationId);
        for (int i = 0; i < 3; i++) {
            Amqp.publishJson(rabbit, "", queue, body, TaskEvents.orderCreatedHeaders(), true);
        }

        // событие обработано (COMPLETED) и только один раз
        Wait.untilTrue(Duration.ofSeconds(20), Duration.ofMillis(500),
                () -> "COMPLETED".equals(paymentStatus(pg, orderId)),
                "платёж не стал COMPLETED: дубликаты OrderCreated должны "
                        + "обрабатываться идемпотентно, а не падать "
                        + "(задача 09: processed_order_events)");
        assertThat(paymentCount(pg, orderId))
                .as("ровно 1 платёж на 3 delivery'я одного события "
                        + "(без идемпотентности — дубли в payments)")
                .isEqualTo(1);
        // маркер: 1 строка в processed_order_events
        Wait.untilTrue(Duration.ofSeconds(10), Duration.ofMillis(500),
                () -> processedEventsCount(pg) >= 1,
                "в processed_order_events нет маркера: идемпотентность "
                        + "(задача 09) фиксирует обработанные события");
        // дубликаты «поглощены», а не снесены в retry/DLQ. Нидемпотентная
        // реализация выдаёт себя не сразу: дубликат → нарушение уникальности
        // → retry-цикл ≈ 1+2+4 с (задача 06) → DLQ. Ждём ПОЛНЫЙ цикл (8 с),
        // чтобы неидемпотентный вариант успел показать себя, и проверяем
        // чистоту.
        try {
            Thread.sleep(8000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        assertThat(mgmtMessages(rb, RabbitConstants.ORDER_CREATED_RETRY_QUEUE))
                .as("дубликат не должен идти в retry (retry-очередь пуста)")
                .isZero();
        assertThat(mgmtMessages(rb, RabbitConstants.DLQ))
                .as("дубликат не должен уходить в DLQ (он не сбой — он "
                        + "«повтор», который гасит идемпотентность)")
                .isZero();
        assertThat(mgmtMessages(rb, queue))
                .as("исходная очередь пуста")
                .isZero();

        // другой заказ — маркеры не ломают нормальный поток
        UUID otherOrderId = UUID.randomUUID();
        Amqp.publishJson(rabbit, "", queue,
                TaskEvents.orderCreatedJson(otherOrderId, "t09-customer-2",
                        new BigDecimal("7.00"), UUID.randomUUID().toString()),
                TaskEvents.orderCreatedHeaders(), true);
        Wait.untilTrue(Duration.ofSeconds(20), Duration.ofMillis(500),
                () -> "COMPLETED".equals(paymentStatus(pg, otherOrderId)),
                "второй заказ должен быть оплачен (маркеры не ломают поток)");
        assertThat(paymentCount(pg, otherOrderId)).isEqualTo(1);
        assertThat(processedEventsCount(pg))
                .as("маркеры: по одному на событие (2 события)")
                .isEqualTo(2);
    }

    private static String paymentStatus(TestPostgres pg, UUID orderId) {
        return (String) Sql.one(pg.jdbcUrl(), pg.username(), pg.password(),
                "SELECT status FROM payments WHERE order_id = ?", orderId);
    }

    private static int paymentCount(TestPostgres pg, UUID orderId) {
        return Sql.count(pg.jdbcUrl(), pg.username(), pg.password(),
                "SELECT count(*) FROM payments WHERE order_id = ?", orderId);
    }

    private static int processedEventsCount(TestPostgres pg) {
        return Sql.count(pg.jdbcUrl(), pg.username(), pg.password(),
                "SELECT count(*) FROM processed_order_events");
    }

    private static int mgmtMessages(TestRabbitBroker rb, String queue) {
        return new com.example.mq.tasks.test.RabbitManagement(rb).messages(queue);
    }
}
