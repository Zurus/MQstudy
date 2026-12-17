package com.example.mq.tasks;

import com.example.mq.tasks.test.TaskContainers;
import com.example.mq.tasks.test.TestKafkaBroker;
import com.example.mq.tasks.test.TestPostgres;
import com.example.mq.tasks.test.TestProps;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIf;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Task29MetaTest (задача 29, финальная самопроверка — НЕ эталонное решение):
 * схематичный каркас интеграционного теста финального инцидента.
 *
 * <p>Сценарий (см. docs/learning-prompts.md, задача 29):
 * <ol>
 *   <li>инцидент: Kafka down + gateway down — заказы создаются (REST 201),
 *       события копятся в outbox / DLT;</li>
 *   <li>возврат Kafka — outbox-события публикуются (relay / операторский
 *       replay), DLT — replay'ем (DlqReplayer);</li>
 *   <li>проверить НАПРЯМУЮ (Kafka/SQL/management): ничего не потеряно
 *       (каждый заказ COMPLETED, ровно по 1 OrderCreated / PaymentCompleted,
 *       дублей нет), lag = 0, DLT пуст, outbox PROCESSED/failed=0,
 *       сводка /internal/recovery у обоих сервисов «здоровая»
 *       (service/startedAt/uptimeSeconds + dlq + outbox-компонент).</li>
 * </ol>
 */
@Disabled("Task29MetaTest: мета-тест задачи 29 — схема (реальные проверки — в Task29Test)")
@Tag("meta")
@Tag("task29")
@EnabledIf("com.example.mq.tasks.test.DockerCondition#isDockerAvailable")
@SpringBootTest(classes = com.example.mq.order.OrderApplication.class,
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class Task29MetaTest {

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry registry) {
        TestProps.db(registry, TaskContainers.pg("orderdb", "test-postgres-init.sql"), "orderdb");
        TestProps.kafka(registry, TaskContainers.kafka());
    }

    @Autowired
    private TestRestTemplate rest;

    @AfterAll
    static void tearDown() {
        TaskContainers.close();
    }

    @Test
    void fullIncident_noLoss_fullRecovery() {
        // 1) Kafka down: createOrder -> 201, событие копится в outbox (PENDING/FAILED)
        //    (TestKafkaBroker.stop()/start() — см. TestKafkaBroker)
        //
        // 2) Kafka up: outbox replay/relay -> PROCESSED; каждый заказ -> COMPLETED,
        //    ровно 1 OrderCreated (KafkaOps.hasEvent / readAllSettled)
        //
        // 3) gateway down (PaymentSimulator): OrderCreated -> DLT (RETRY_EXHAUSTED);
        //    gateway up: DLT replay -> 1 платёж, 1 маркер, 1 PaymentCompleted
        //
        // 4) GET /internal/recovery (оба сервиса): 200, dlq = 0, outbox failed = 0
        assertThat(rest.getForObject("/actuator/health", String.class)).contains("UP");
    }
}
