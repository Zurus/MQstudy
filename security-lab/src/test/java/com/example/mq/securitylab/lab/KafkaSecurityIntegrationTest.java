package com.example.mq.securitylab.lab;

import com.example.mq.common.KafkaConstants;
import com.example.mq.securitylab.lab.kafka.SecureKafkaCluster;
import com.example.mq.securitylab.test.DockerCondition;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.NotEnoughReplicasException;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.TestMethodOrder;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Этап 15: интеграционные тесты защищённого 3-брокерного Kafka-кластера
 * (Testcontainers, KRaft, SASL_SSL + ACL).
 *
 * <p>Проверяемая модель:
 * <ul>
 *   <li>producer может публиковать ТОЛЬКО в разрешённый ACL-топик;</li>
 *   <li>consumer может читать ТОЛЬКО разрешённый ACL-топик;</li>
 *   <li>неавторизованный принципал (интрудер) отклоняется: ни publish,
 *       ни read, ни describeTopics;</li>
 *   <li>acks=all + RF=3 + min.insync.replicas=2: кластер переживает
 *       остановку одного брокера (записи и читка продолжаются), а при
 *       остановке двух — отклоняет записи (NotEnoughReplicas) вместо
 *       их потери.</li>
 * </ul>
 *
 * <p>Запуск: {@code mvn -pl security-lab verify}. Без Docker — skip.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
public class KafkaSecurityIntegrationTest {

    private static SecureKafkaCluster cluster;

    @BeforeAll
    void startCluster() throws Exception {
        Assumptions.assumeTrue(DockerCondition.isDockerAvailable(),
                "Docker недоступен — security-lab IT пропущены");
        cluster = new SecureKafkaCluster();
        cluster.start();
    }

    @AfterAll
    void stopCluster() {
        if (cluster != null) {
            cluster.close();
        }
    }

    // ---------- 1. безопасность: неавторизованный доступ отклоняется ----------

    @Test
    @Order(1)
    void intruderCannotPublishToAllowedTopic() {
        Properties p = cluster.producerConfigs(
                SecureKafkaCluster.INTRUDER, SecureKafkaCluster.INTRUDER_PASSWORD);
        p.put("delivery.timeout.ms", "15000");
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(p)) {
            Throwable e = null;
            try {
                producer.send(new ProducerRecord<>(KafkaConstants.ORDERS_EVENTS_TOPIC,
                                "intruder-key", "intruder-payload"))
                        .get(30, TimeUnit.SECONDS);
            } catch (Throwable t) {
                e = t;
            }
            assertThat(e).isInstanceOf(ExecutionException.class);
            assertThat(causeChain(e)).anyMatch(c -> c instanceof TopicAuthorizationException);
        }
    }

    @Test
    @Order(2)
    void intruderCannotReadAllowedTopic() {
        Properties p = cluster.consumerConfigs(
                SecureKafkaCluster.INTRUDER, SecureKafkaCluster.INTRUDER_PASSWORD,
                "intruder-group");
        int received = 0;
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(p)) {
            consumer.subscribe(List.of(KafkaConstants.ORDERS_EVENTS_TOPIC));
            long deadline = System.currentTimeMillis() + 4000;
            while (System.currentTimeMillis() < deadline) {
                received += consumer.poll(Duration.ofSeconds(1)).count();
            }
        }
        assertThat(received).as("intruder не должен получать сообщения из orders.events").isEqualTo(0);

        // describeTopics от имени intruder тоже отклонён (ошибка приходит
        // через KafkaFuture по топике — в 3.x all() возвращает TopicDescription)
        try (Admin admin = Admin.create(cluster.adminClientConfigs(
                SecureKafkaCluster.INTRUDER, SecureKafkaCluster.INTRUDER_PASSWORD))) {
            var futures = admin.describeTopics(List.of(KafkaConstants.ORDERS_EVENTS_TOPIC))
                    .topicNameValues();
            assertThatThrownBy(() ->
                    futures.get(KafkaConstants.ORDERS_EVENTS_TOPIC).get(10, TimeUnit.SECONDS))
                    .satisfies(t -> assertThat(causeChain(t))
                            .anyMatch(c -> c instanceof TopicAuthorizationException));
        }
    }

    // ---------- 2. безопасность: разрешённый доступ работает ----------

    @Test
    @Order(3)
    void producerCanPublishOnlyToAllowedTopic() throws Exception {
        Properties p = cluster.producerConfigs(
                SecureKafkaCluster.ORDERS_PRODUCER, SecureKafkaCluster.ORDERS_PRODUCER_PASSWORD);
        p.put("delivery.timeout.ms", "20000");
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(p)) {
            // 5 событий в разрешённый топик (acks=all)
            List<java.util.concurrent.Future<?>> futures = new ArrayList<>();
            for (int i = 0; i < 5; i++) {
                futures.add(producer.send(new ProducerRecord<>(KafkaConstants.ORDERS_EVENTS_TOPIC,
                        "order-" + i, "{\"eventId\":\"evt-" + i + "\",\"eventType\":\"OrderCreated\"}")));
            }
            for (int i = 0; i < futures.size(); i++) {
                futures.get(i).get(30, TimeUnit.SECONDS);
            }
            // в НЕРАЗРЕШЁНЫЙ топик — отказ
            Throwable e = null;
            try {
                producer.send(new ProducerRecord<>(KafkaConstants.PAYMENTS_EVENTS_TOPIC,
                                "order-x", "not-mine"))
                        .get(30, TimeUnit.SECONDS);
            } catch (Throwable t) {
                e = t;
            }
            assertThat(e).isInstanceOf(ExecutionException.class);
            assertThat(causeChain(e)).anyMatch(c -> c instanceof TopicAuthorizationException);
        }
    }

    @Test
    @Order(4)
    void consumerCanReadOnlyAllowedTopic() {
        Properties p = cluster.consumerConfigs(
                SecureKafkaCluster.ORDERS_CONSUMER, SecureKafkaCluster.ORDERS_CONSUMER_PASSWORD,
                "orders-consumer-group");
        Set<String> seen = new HashSet<>();
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(p)) {
            consumer.subscribe(List.of(KafkaConstants.ORDERS_EVENTS_TOPIC));
            long deadline = System.currentTimeMillis() + 30_000;
            while (seen.size() < 5 && System.currentTimeMillis() < deadline) {
                for (ConsumerRecord<String, String> rec : consumer.poll(Duration.ofSeconds(1))) {
                    seen.add(rec.value());
                }
            }
            assertThat(seen).as("consumer получил 5 событий из разрешённого топика")
                    .hasSize(5);
            for (int i = 0; i < 5; i++) {
                final int idx = i;
                assertThat(seen).anyMatch(v -> v.contains("\"eventId\":\"evt-" + idx + "\""));
            }
            // commitSync: проверка ACL на consumer group (Read+Write)
            consumer.commitSync();
        }

        // чужой топик — 0 сообщений
        Properties p2 = cluster.consumerConfigs(
                SecureKafkaCluster.ORDERS_CONSUMER, SecureKafkaCluster.ORDERS_CONSUMER_PASSWORD,
                "orders-consumer-group-forbidden-probe");
        int received = 0;
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(p2)) {
            consumer.subscribe(List.of(KafkaConstants.PAYMENTS_EVENTS_TOPIC));
            long deadline = System.currentTimeMillis() + 4000;
            while (System.currentTimeMillis() < deadline) {
                received += consumer.poll(Duration.ofSeconds(1)).count();
            }
        }
        assertThat(received).as("orders-consumer не должен видеть payments.events").isEqualTo(0);
    }

    // ---------- 3. отказоустойчивость: acks=all + RF=3 + min.insync.replicas=2 ----------

    @Test
    @Order(5)
    void acksAllSurvivesBrokerShutdown() throws Exception {
        cluster.provisionSurvivalTopic();

        Properties producerProps = cluster.producerConfigs(
                SecureKafkaCluster.ORDERS_PRODUCER, SecureKafkaCluster.ORDERS_PRODUCER_PASSWORD);
        Set<String> eventIds = new HashSet<>();

        // 10 событий до остановки брокера
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(producerProps)) {
            for (int i = 0; i < 10; i++) {
                producer.send(new ProducerRecord<>(SecureKafkaCluster.SURVIVAL_TOPIC, i % 3,
                        "k-" + i, "{\"eventId\":\"s-" + i + "\"}")).get(30, TimeUnit.SECONDS);
                eventIds.add("s-" + i);
            }
        }

        // Убиваем один брокер (docker stop)
        cluster.stopBroker(1);
        Thread.sleep(3000);

        // Записи продолжаются: acks=all подтверждается оставшимися 2 репликами (ISR=2 >= minISR=2)
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(producerProps)) {
            for (int i = 10; i < 20; i++) {
                producer.send(new ProducerRecord<>(SecureKafkaCluster.SURVIVAL_TOPIC, i % 3,
                        "k-" + i, "{\"eventId\":\"s-" + i + "\"}")).get(30, TimeUnit.SECONDS);
                eventIds.add("s-" + i);
            }
        }

        // Читка: все 20 событий, включая 10, записанных ДО остановки
        Properties consumerProps = cluster.consumerConfigs(
                SecureKafkaCluster.ORDERS_CONSUMER, SecureKafkaCluster.ORDERS_CONSUMER_PASSWORD,
                SecureKafkaCluster.SURVIVAL_GROUP);
        Set<String> consumed = new HashSet<>();
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consumerProps)) {
            consumer.subscribe(List.of(SecureKafkaCluster.SURVIVAL_TOPIC));
            long deadline = System.currentTimeMillis() + 30_000;
            while (consumed.size() < 20 && System.currentTimeMillis() < deadline) {
                for (ConsumerRecord<String, String> rec : consumer.poll(Duration.ofSeconds(1))) {
                    consumed.add(rec.value());
                }
            }
            consumer.commitSync();
        }
        assertThat(consumed).as("все 20 событий доступны, хотя один брокер мёртв")
                .containsAll(eventIds)
                .hasSize(20);

        // Возвращаем брокера и ждём, пока ISR вернётся к 3
        cluster.startBroker(1);
        cluster.waitForIsr(SecureKafkaCluster.SURVIVAL_TOPIC, 3, Duration.ofMinutes(2));
    }

    @Test
    @Order(6)
    void minInsyncReplicasRejectsWritesWhenMajorityLost() throws Exception {
        // Убиваем ДВА брокера: ISR каждого топика сжимается до 1 < minISR=2
        cluster.stopBroker(1);
        cluster.stopBroker(2);
        Thread.sleep(3000);

        Properties p = cluster.producerConfigs(
                SecureKafkaCluster.ORDERS_PRODUCER, SecureKafkaCluster.ORDERS_PRODUCER_PASSWORD);
        p.put("delivery.timeout.ms", "15000");
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(p)) {
            // acks=all не может быть выполнен: нет большинства реплик
            Throwable e = null;
            try {
                producer.send(new ProducerRecord<>(SecureKafkaCluster.SURVIVAL_TOPIC, 0,
                                "k-x", "{\"eventId\":\"s-999\"}"))
                        .get(30, TimeUnit.SECONDS);
            } catch (Throwable t) {
                e = t;
            }
            assertThat(e).isInstanceOf(ExecutionException.class);
            assertThat(causeChain(e)).anyMatch(c -> c instanceof NotEnoughReplicasException);
        }

        // Возвращаем брокеров, ISR восстанавливается, запись снова возможна
        cluster.startBroker(1);
        cluster.startBroker(2);
        cluster.waitForIsr(SecureKafkaCluster.SURVIVAL_TOPIC, 3, Duration.ofMinutes(2));

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(cluster.producerConfigs(
                SecureKafkaCluster.ORDERS_PRODUCER, SecureKafkaCluster.ORDERS_PRODUCER_PASSWORD))) {
            producer.send(new ProducerRecord<>(SecureKafkaCluster.SURVIVAL_TOPIC, 0,
                    "k-recover", "{\"eventId\":\"s-recovered\"}")).get(30, TimeUnit.SECONDS);
        }
    }

    // ---------- хелперы ----------

    private static List<Throwable> causeChain(Throwable t) {
        List<Throwable> chain = new ArrayList<>();
        for (Throwable x = t; x != null && !chain.contains(x); x = x.getCause()) {
            chain.add(x);
        }
        return chain;
    }
}
