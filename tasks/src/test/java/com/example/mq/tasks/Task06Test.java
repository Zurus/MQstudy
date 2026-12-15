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
import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Задача 06 RabbitRetry (docs/learning-map.md).
 *
 * <p>Что проверяется НАПРЯМУЮ (management API + SQL; сообщение «кидается»
 * прямым AMQP-клиентом):
 * <ul>
 *   <li>fail-all → попытки с EXPONENTIAL BACKOFF: между доставлениями
 *       видны задержки (≈1 с, ≈2 с — MqProperties: base 1 s, ×2),
 *       сообщение ходит через retry-очередь (messages_published у неё —
 *       у retry-очереди нет consumer'ов, TTL-дед-леттер);</li>
 *   <li>после снятия сбоя — платёж COMPLETED, событие обработано
 *       РОВНО ОДИН раз (1 строка в payments, очередь пуста).</li>
 * </ul>
 *
 * <p>Сбой снимаем после ПЕРВОЙ повторной доставки: событие успевает
 * пройти два backoff-интервала, а потом успешно обработывается —
 * и «расход» retry-цикла (x-retry-count) проверяет задача 07.
 */
@Disabled("Задача 06 RabbitRetry: включите после выполнения задач 01-05 "
        + "(снять @Disabled, перенести @Tag(\"current\") — см. docs/learning-prompts.md)")
@Tag("task06")
@EnabledIf("com.example.mq.tasks.test.DockerCondition#isDockerAvailable")
@SpringBootTest(classes = PaymentApplication.class,
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class Task06Test {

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
    void transientFailure_retryWithBackoff_thenProcessedOnce() {
        TestPostgres pg = TaskContainers.pg("paymentdb");
        TestRabbitBroker rb = TaskContainers.rabbit();
        RabbitManagement mgmt = new RabbitManagement(rb);
        RabbitTemplate rabbit = Amqp.template(rb);
        String queue = RabbitConstants.ORDER_CREATED_QUEUE;

        rest.postForEntity("/internal/simulator/fail-all", null, Void.class);

        UUID orderId = UUID.randomUUID();
        Instant t0 = Instant.now();
        Amqp.publishJson(rabbit, "", queue,
                TaskEvents.orderCreatedJson(orderId, "t06-customer",
                        new BigDecimal("10.00"), UUID.randomUUID().toString()),
                TaskEvents.orderCreatedHeaders(), true);

        // первая попытка упала, backoff №1 прошёл — сообщение доставлено 2-й раз
        Instant[] t2 = new Instant[1];
        Wait.untilTrue(Duration.ofSeconds(20), Duration.ofMillis(200),
                () -> {
                    if (t2[0] == null && mgmt.deliveryCount(queue) >= 2) {
                        t2[0] = Instant.now();
                    }
                    return t2[0] != null;
                },
                "delivery_count не вырос до 2: после сбоя сообщение должно "
                        + "уйти в retry-очередь (TTL) и вернуться "
                        + "(задача 06: retry с backoff). Если в логах «задача 01/04» "
                        + "— сначала базовый listener с manual ack");

        // сбой снимаем: следующая (3-я) доставка обработается успешно
        rest.delete("/internal/simulator/fail-all");
        Wait.untilTrue(Duration.ofSeconds(30), Duration.ofMillis(500),
                () -> "COMPLETED".equals(paymentStatus(pg, orderId)),
                "после снятия fail-all платёж не стал COMPLETED (SQL paymentdb)");
        Instant tEnd = Instant.now();

        // (1) backoff №1 (≈1 с) виден: от публикации до 2-й доставки ≥0.8 с
        assertThat(Duration.between(t0, t2[0]))
                .as("первый backoff (≈1 с, exponential из MqProperties) должен "
                        + "быть виден как задержка между доставлениями; "
                        + "было: %s. Быстрый цикл без задержки = retry без backoff",
                        Duration.between(t0, t2[0]))
                .isGreaterThanOrEqualTo(Duration.ofMillis(800));
        // (2) backoff №2 (≈2 с) виден: от 2-й доставки до успеха ≥1.5 с
        assertThat(Duration.between(t2[0], tEnd))
                .as("второй backoff (≈2 с) должен быть виден: от 2-й доставки "
                        + "до успешной обработки прошло %s", Duration.between(t2[0], tEnd))
                .isGreaterThanOrEqualTo(Duration.ofMillis(1500));

        // (3) retry-очередь реально участвует (в неё публиковались
        //     retry-копии; у неё нет consumer'ов — TTL-дед-леттер,
        //     поэтому метка — messages_published, а не delivery_count)
        assertThat(mgmt.messagesPublished(RabbitConstants.ORDER_CREATED_RETRY_QUEUE))
                .as("retry-очередь %s должна использоваться для backoff "
                        + "(messages_published > 0); было: %s. Если 0 — retry "
                        + "делается другим способом (например, nack/requeue "
                        + "без задержки — это не backoff)",
                        RabbitConstants.ORDER_CREATED_RETRY_QUEUE,
                        mgmt.messagesPublished(RabbitConstants.ORDER_CREATED_RETRY_QUEUE))
                .isGreaterThan(0);

        // (4) ровно один раз, без остатков
        assertThat(paymentCount(pg, orderId))
                .as("событие обработано ровно один раз (1 строка в payments)")
                .isEqualTo(1);
        assertThat(mgmt.messages(queue)).as("исходная очередь пуста").isZero();
        assertThat(mgmt.unacked(queue)).as("in-flight 0").isZero();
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
