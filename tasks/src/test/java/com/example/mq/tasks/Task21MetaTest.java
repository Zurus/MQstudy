package com.example.mq.tasks;

import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIf;

/**
 * Метазадание 21 (docs/learning-map.md, P9): мета-проверка надёжности
 * saga-стака (идемпотентность + outbox + inbox + компенсация + конкуренция).
 *
 * <p>СХЕМАТИЧЕСКОЕ ОПИСАНИЕ — напишите IT сами (заполните метод ниже):
 *
 * <ul>
 *   <li><b>Поднять</b>: Testcontainers Kafka + Postgres (orderdb +
 *       paymentdb + inventorydb); order-service (@SpringBootTest) +
 *       payment-service + inventory-service (ServiceApps), Kafka-режим
 *       ({@code app.kafka.enabled=true}, общий брокер через
 *       {@link com.example.mq.tasks.test.TaskContainers#kafka()} /
 *       {@link com.example.mq.tasks.test.TestProps#dbAndKafkaArgs});</li>
 *   <li><b>Сценарий</b>: 5 заказов — 3 «обычных» → CONFIRMED; 1 при
 *       out-of-stock (inventory-симулятор) → CANCELLED (компенсация);
 *       на 1 заказ — дубли (тот же eventId) и дубль с новым eventId;
 *       параллельные резервы (несколько eventIds, один order+product);</li>
 *   <li><b>Проверки — напрямую</b>: «голый» Kafka-consumer / Admin
 *       ({@link com.example.mq.tasks.test.KafkaOps}: записи тем,
 *       describeGroups, lag) + SQL (orders/payments/reservations/processed_*
 *       и outbox) — REST только как вход (POST /api/orders).
 *       Итог: ровно по одному событию каждого типа на заказ (без дублей),
 *       статусы 3×CONFIRMED + 1×CANCELLED, платёж/резерв — один на заказ,
 *       lag всех групп = 0, остаток товара ≥ 0;</li>
 *   <li><b>Ограничения</b>: один {@code @Test} на сценарий,
 *       {@code @BeforeAll}/{@code @AfterAll} на контейнеры,
 *       {@link com.example.mq.tasks.test.Wait#untilTrue} вместо
 *       {@code Thread.sleep} там, где уместно, {@code @Disabled} снят,
 *       тег {@code @Tag("meta")}.</li>
 * </ul>
 *
 * <p>Ориентиры: Task15Test..Task21Test (P9), эталонные
 * SagaIntegrationTest / IdempotencyIntegrationTest /
 * PaymentConcurrencyIntegrationTest (reference/v1.0).
 */
@Disabled("Метазадание 21: напишите IT по описанию выше (заполнить метод, снять @Disabled)")
@Tag("meta")
@EnabledIf("com.example.mq.tasks.test.DockerCondition#isDockerAvailable")
class Task21MetaTest {

    @Test
    void meta21_writeYourIntegrationTestHere() {
        // TODO: напишите IT по схематическому описанию в javadoc:
        //   - поднять: Kafka + Postgres + order/payment/inventory (Kafka-режим);
        //   - сценарий: 5 заказов (3 happy + 1 out-of-stock + дубли + параллельные резервы);
        //   - проверка: напрямую (KafkaOps: consumer + Admin) и SQL — ровно по одному
        //     событию на заказ, статусы 3×CONFIRMED + 1×CANCELLED, lag 0, остаток ≥ 0.
        throw new UnsupportedOperationException(
                "метазадание 21: IT ещё не написан — см. описания в javadoc этого класса");
    }
}
