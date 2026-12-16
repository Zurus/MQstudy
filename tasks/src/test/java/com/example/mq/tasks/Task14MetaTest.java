package com.example.mq.tasks;

import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIf;

/**
 * Метазадание 14 (docs/learning-map.md, P8): мета-проверка Kafka-стака.
 *
 * <p>СХЕМАТИЧЕСКОЕ ОПИСАНИЕ — напишите IT сами (заполните метод ниже):
 *
 * <ul>
 *   <li><b>Поднять</b>: Testcontainers Kafka + Postgres (orderdb + paymentdb),
 *       order-service и payment-service в Kafka-режиме
 *       ({@code app.kafka.enabled=true}, общий брокер через
 *       {@code TaskContainers.kafka()} / {@code TestProps.dbAndKafkaArgs});</li>
 *   <li><b>Сценарий</b>: 3 заказа → в orders.events 3 события (key=orderId);
 *       payment-service (group payments-group) создаёт 3 платежа COMPLETED;
 *       после этого — остановка listener'а (KafkaListenerEndpointRegistry),
 *       новый заказ, рестарт: без потерь и дублей, lag 0;</li>
 *   <li><b>Проверки — напрямую</b>: «голый» Kafka-consumer / Admin
 *       ({@link com.example.mq.tasks.test.KafkaOps}: записи темы,
 *       describeGroups, listConsumerGroupOffsets) + SQL (payments) —
 *       REST только как вход (POST /api/orders);</li>
 *   <li><b>Ограничения</b>: один {@code @Test} на сценарий,
 *       {@code @BeforeAll}/{@code @AfterAll} на контейнеры,
 *       {@code Wait.untilTrue} вместо {@code Thread.sleep} там, где
 *       уместно, {@code @Disabled} снят, тег {@code @Tag("meta")}.</li>
 * </ul>
 *
 * <p>Ориентиры: Task10Test..Task14Test (P8), эталонные
 * KafkaIntegrationTest / RecoveryIntegrationTest (reference/v1.0).
 */
@Disabled("Метазадание 14: напишите IT по описанию выше (заполнить метод, снять @Disabled)")
@Tag("meta")
@EnabledIf("com.example.mq.tasks.test.DockerCondition#isDockerAvailable")
class Task14MetaTest {

    @Test
    void meta14_writeYourIntegrationTestHere() {
        // TODO: напишите IT по схематическому описанию в javadoc:
        //   - поднять: Kafka + Postgres + order-service + payment-service (Kafka-режим);
        //   - сценарий: 3 заказа → 3 события в orders.events → 3 платежа COMPLETED;
        //     остановка listener'а → новый заказ → рестарт → no loss / no dups / lag 0;
        //   - проверка: напрямую (KafkaOps: consumer + Admin) и SQL; REST только вход.
        throw new UnsupportedOperationException(
                "метазадание 14: IT ещё не написан — см. описания в javadoc этого класса");
    }
}
