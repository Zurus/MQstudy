package com.example.mq.tasks;

import com.example.mq.common.KafkaConstants;
import com.example.mq.order.OrderApplication;
import com.example.mq.tasks.test.KafkaOps;
import com.example.mq.tasks.test.ServiceApps;
import com.example.mq.tasks.test.TaskContainers;
import com.example.mq.tasks.test.TestKafkaBroker;
import com.example.mq.tasks.test.TestProps;
import com.example.mq.tasks.test.Wait;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.Producer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.condition.EnabledIf;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Задача 11 KafkaPartitions (docs/learning-map.md): тема orders.events —
 * 3 партиции, publisher пишет с key=orderId (порядок per-order).
 *
 * <p>Проверки — НАПРЯМУЮ:
 * <ul>
 *   <li>Admin describeTopics: тема существует и имеет 3 партиции;</li>
 *   <li>«голый» consumer: 15 заказов → 15 записей с key=orderId,
 *       распределённых между партициями;</li>
 *   <li>записи с одинаковым key всегда в ОДНОЙ партиции (per-order
 *       ordering — детерминированно, «голым» producer'ом).</li>
 * </ul>
 *
 * <p>Поднято: только order-service (Kafka-режим) + Kafka + orderdb
 * (payment-service не нужен — проверяется producer'ская сторона).
 */
@Disabled("Задача 11 KafkaPartitions: включите после выполнения (снять @Disabled — см. docs/learning-prompts.md)")
@Tag("task11")
@EnabledIf("com.example.mq.tasks.test.DockerCondition#isDockerAvailable")
@SpringBootTest(classes = OrderApplication.class,
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class Task11Test {

    static final ServiceApps APPS = new ServiceApps();
    static final int ORDERS = 15;

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry registry) {
        TestProps.db(registry, TaskContainers.pg("orderdb"), "orderdb");
        TestProps.kafka(registry, TaskContainers.kafka());
    }

    @Autowired
    private TestRestTemplate rest; // к order-service (вход)

    @AfterAll
    static void tearDown() {
        APPS.close();
        TaskContainers.close();
    }

    @Test
    void partitions_threePartitions_keyOrdering() {
        TestKafkaBroker kafka = TaskContainers.kafka();
        String bootstrap = kafka.bootstrapServers();

        // 15 заказов с разными key (publisher пишет key=orderId)
        List<UUID> orderIds = new ArrayList<>();
        for (int i = 0; i < ORDERS; i++) {
            ResponseEntity<Map> created = rest.postForEntity("/api/orders",
                    orderRequest("t11-customer-" + i, new BigDecimal("100.00")), Map.class);
            assertThat(created.getStatusCode().value())
                    .as("POST /api/orders №%s: должен вернуть 201 (получено: %s, тело: %s) — "
                                    + "смотри логи order-service (Kafka-режим, задачи 10/17: "
                                    + "publisher'ы — заглушки)",
                            i, created.getStatusCode().value(), created.getBody())
                    .isEqualTo(201);
            orderIds.add(UUID.fromString(String.valueOf(created.getBody().get("id"))));
        }

        try (Admin admin = KafkaOps.admin(bootstrap);
             KafkaConsumer<String, String> reader = KafkaOps.consumer(
                     bootstrap, "task11-verify-" + UUID.randomUUID());
             Producer<String, String> producer = KafkaOps.producer(bootstrap)) {

            // 1) тема существует и имеет 3 партиции
            Wait.untilTrue(Duration.ofSeconds(30), Duration.ofMillis(500),
                    () -> KafkaOps.partitionCount(admin, KafkaConstants.ORDERS_EVENTS_TOPIC) == 3,
                    "тема orders.events должна иметь 3 партиции (факт: %s). "
                            + "Создай тему через KafkaAdmin + NewTopic в KafkaConfig order-service "
                            + "(задача 11): new NewTopic(KafkaConstants.ORDERS_EVENTS_TOPIC, 3, 1)",
                    KafkaOps.partitionCount(admin, KafkaConstants.ORDERS_EVENTS_TOPIC));

            // 2) все 15 записей с key=orderId есть в теме
            Set<String> expected = orderIds.stream().map(UUID::toString).collect(Collectors.toSet());
            Map<String, ConsumerRecord<String, String>> records =
                    KafkaOps.collect(reader, KafkaConstants.ORDERS_EVENTS_TOPIC,
                            expected, Duration.ofSeconds(30));
            assertThat(records)
                    .as("в orders.events не все записи с key=orderId (найдено %s из %s): "
                            + "publisher должен ставить key=orderId (задача 11)",
                            records.size(), ORDERS)
                    .hasSize(ORDERS);

            // 3) распределение: разные key -> записи в РАЗНЫХ партициях
            Set<Integer> used = records.values().stream()
                    .map(ConsumerRecord::partition).collect(Collectors.toSet());
            assertThat(used)
                    .as("записи с разными key должны распределяться между партициями "
                            + "(факт: %s из 3). Если все в одной — publisher пишет с "
                            + "фиксированной партицией вместо key=orderId", used)
                    .hasSizeGreaterThan(1);

            // 4) per-order ordering: все события одного orderId — в одной партиции.
            //    Проверка детерминированная: 10 записей с ОДИНАКОВЫМ key всегда
            //    попадают в одну и ту же партицию (murmur-хеш key в default partitioner).
            Set<String> keys = records.keySet();
            Map<String, Set<Integer>> partitionsByKey = records.values().stream()
                    .collect(Collectors.groupingBy(ConsumerRecord::key,
                            Collectors.mapping(ConsumerRecord::partition, Collectors.toSet())));
            partitionsByKey.forEach((key, partitions) ->
                    assertThat(partitions)
                            .as("все события одного orderId (%s) должны быть в одной "
                                    + "партиции (факт: %s)", key, partitions)
                            .hasSize(1));
            assertThat(keys).hasSize(ORDERS);

            UUID fixedKey = UUID.randomUUID();
            Set<Integer> fixedKeyPartitions = new HashSet<>();
            for (int i = 0; i < 10; i++) {
                fixedKeyPartitions.add(KafkaOps.send(producer,
                        KafkaConstants.ORDERS_EVENTS_TOPIC, fixedKey.toString(),
                        "{\"n\":" + i + "}").partition());
            }
            assertThat(fixedKeyPartitions)
                    .as("10 записей с одинаковым key (orderId) должны попасть в ОДНУ "
                            + "партицию — per-order ordering (факт: %s)", fixedKeyPartitions)
                    .hasSize(1);
        }
    }

    private static Map<String, Object> orderRequest(String customerId, BigDecimal amount) {
        return Map.of("customerId", customerId, "amount", amount,
                "productId", "product-1", "quantity", 1);
    }
}
