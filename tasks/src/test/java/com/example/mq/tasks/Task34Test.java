package com.example.mq.tasks;

import com.example.mq.common.KafkaConstants;
import com.example.mq.securitylab.lab.kafka.SecureKafkaCluster;
import com.example.mq.securitylab.lab.rabbit.SecureRabbitCluster;
import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.TestMethodOrder;
import org.junit.jupiter.api.condition.EnabledIf;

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
 * Задача 34: Security — Auth (SASL/ACL + vhost/permissions)
 * (docs/learning-map.md, P11).
 *
 * <p>Авторизация: кто ты (SASL/PLAIN, AMQP-аутентификация) + что можешь
 * (ACL / permissions). Per-service: у каждого сервиса СВОЙ пользователь
 * + СВОИ права — «своя» тема OK, «чужая» — отказ. Интрузер (валидный
 * логин, чужие права) — не проходит.
 *
 * <p>Инфраструктура (Testcontainers, security-lab test-jar):
 * <ul>
 *   <li><b>Kafka</b>: SecureKafkaCluster — 3 брокера KRaft, SASL_SSL,
 *       ACL (orders.events: orders-producer пишет / orders-consumer читает;
 *       payments.events: только payments-consumer), intruder — без прав;</li>
 *   <li><b>RabbitMQ</b>: SecureRabbitCluster (1 нода, AMQPS) — per-service
 *       vhost'ы (orders/payments) + минимальные permission-регулярки.</li>
 * </ul>
 *
 * <p>Проверки:
 * <ol>
 *   <li>Kafka: интрузер publish -> TopicAuthorizationException, read -> 0,
 *       describeTopics -> отказ; orders-producer: 5 записей в orders.events OK,
 *       payments.events -> refused; orders-consumer: 5 записей + commitSync OK,
 *       payments.events -> 0;</li>
 *   <li>Rabbit (AMQPS, vhost): guest/guest -> ACCESS_REFUSED; cross-vhost ->
 *       refused; producer без read-права -> consume refused; intruder (пустые
 *       permissions) -> ни read, ни write.</li>
 * </ol>
 *
 * <p>Эталон: git show reference/v1.0:security-lab/src/test/java/com/example/mq/securitylab/lab/KafkaSecurityIntegrationTest.java
 * и RabbitSecurityIntegrationTest.java.
 */
@Disabled("Задача 34 Security (SASL/ACL + vhost/permissions): включите после выполнения (снять @Disabled — см. docs/learning-prompts.md)")
@Tag("task34")
@EnabledIf("com.example.mq.tasks.test.DockerCondition#isDockerAvailable")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class Task34Test {

    private static SecureKafkaCluster kafka;
    private static SecureRabbitCluster rabbit;

    @BeforeAll
    void startClusters() throws Exception {
        kafka = new SecureKafkaCluster();
        kafka.start();
        rabbit = new SecureRabbitCluster(1, false);
        rabbit.start();
    }

    @AfterAll
    void stopClusters() {
        if (kafka != null) {
            kafka.close();
        }
        if (rabbit != null) {
            rabbit.close();
        }
    }

    // ============================ Kafka: SASL/ACL ============================

    @Test
    @Order(1)
    void kafka_intruderCannotPublishOrRead() {
        // publish: TopicAuthorizationException (не «не знает», а «нет права»)
        Properties p = kafka.producerConfigs(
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
            assertThat(causeChain(e))
                    .as("intruder publish: TopicAuthorizationException в цепочке")
                    .anyMatch(c -> c instanceof TopicAuthorizationException);
        }

        // read: 0 сообщений
        Properties cp = kafka.consumerConfigs(
                SecureKafkaCluster.INTRUDER, SecureKafkaCluster.INTRUDER_PASSWORD,
                "task34-intruder-group");
        int received = 0;
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(cp)) {
            consumer.subscribe(List.of(KafkaConstants.ORDERS_EVENTS_TOPIC));
            long deadline = System.currentTimeMillis() + 4000;
            while (System.currentTimeMillis() < deadline) {
                received += consumer.poll(Duration.ofSeconds(1)).count();
            }
        }
        assertThat(received).as("intruder не должен получать сообщения из orders.events").isZero();

        // describeTopics: отказ
        try (Admin admin = Admin.create(kafka.adminClientConfigs(
                SecureKafkaCluster.INTRUDER, SecureKafkaCluster.INTRUDER_PASSWORD))) {
            var futures = admin.describeTopics(List.of(KafkaConstants.ORDERS_EVENTS_TOPIC))
                    .topicNameValues();
            assertThatThrownBy(() ->
                            futures.get(KafkaConstants.ORDERS_EVENTS_TOPIC).get(10, TimeUnit.SECONDS))
                    .satisfies(t -> assertThat(causeChain(t))
                            .anyMatch(c -> c instanceof TopicAuthorizationException));
        }
    }

    @Test
    @Order(2)
    void kafka_ordersProducer_canPublishOwnTopic_only() throws Exception {
        Properties p = kafka.producerConfigs(
                SecureKafkaCluster.ORDERS_PRODUCER, SecureKafkaCluster.ORDERS_PRODUCER_PASSWORD);
        p.put("delivery.timeout.ms", "20000");
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(p)) {
            // 5 событий в разрешённый топик (acks=all)
            List<java.util.concurrent.Future<?>> futures = new ArrayList<>();
            for (int i = 0; i < 5; i++) {
                futures.add(producer.send(new ProducerRecord<>(KafkaConstants.ORDERS_EVENTS_TOPIC,
                        "order-" + i, "{\"eventId\":\"evt-" + i + "\",\"eventType\":\"OrderCreated\"}")));
            }
            for (java.util.concurrent.Future<?> f : futures) {
                f.get(30, TimeUnit.SECONDS);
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
            assertThat(causeChain(e))
                    .as("orders-producer: payments.events -> TopicAuthorizationException")
                    .anyMatch(c -> c instanceof TopicAuthorizationException);
        }
    }

    @Test
    @Order(3)
    void kafka_ordersConsumer_canReadOwnTopic_commitSync_ok_foreignZero() {
        Properties p = kafka.consumerConfigs(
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
            assertThat(seen).as("consumer получил 5 событий из разрешённого топика").hasSize(5);
            // commitSync: ACL consumer group (Read + Write) — проходит
            consumer.commitSync();
        }

        // чужой топик: 0 сообщений
        Properties p2 = kafka.consumerConfigs(
                SecureKafkaCluster.ORDERS_CONSUMER, SecureKafkaCluster.ORDERS_CONSUMER_PASSWORD,
                "task34-foreign-probe");
        int received = 0;
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(p2)) {
            consumer.subscribe(List.of(KafkaConstants.PAYMENTS_EVENTS_TOPIC));
            long deadline = System.currentTimeMillis() + 4000;
            while (System.currentTimeMillis() < deadline) {
                received += consumer.poll(Duration.ofSeconds(1)).count();
            }
        }
        assertThat(received)
                .as("orders-consumer не должен видеть payments.events (чужая тема)").isZero();
    }

    // ============================ RabbitMQ: AMQPS + vhost + permissions ============================

    @Test
    @Order(4)
    void rabbit_anonymousAndCrossVhostRefused() {
        // guest/guest (аноним) удалён: ACCESS_REFUSED на любом vhost
        for (String vhost : new String[]{SecureRabbitCluster.VHOST_ORDERS, "/"}) {
            Exception e = probe(() -> rabbit.connectionFactory(0, "guest", "guest", vhost)
                    .newConnection("task34-guest-probe"));
            assertThat(authRefused(e))
                    .as("guest/guest на vhost %s должен быть отклонён", vhost)
                    .isTrue();
        }
        // cross-vhost: order-producer существует ТОЛЬКО в vhost orders
        Exception e = probe(() -> rabbit.connectionFactory(0,
                SecureRabbitCluster.ORDER_PRODUCER, SecureRabbitCluster.ORDER_PRODUCER_PASSWORD,
                SecureRabbitCluster.VHOST_PAYMENTS).newConnection("task34-cross-probe"));
        assertThat(authRefused(e))
                .as("order-producer в vhost payments должен быть отклонён").isTrue();
    }

    @Test
    @Order(5)
    void rabbit_producerCanWriteButNotRead() throws Exception {
        ConnectionFactory cf = rabbit.connectionFactory(0,
                SecureRabbitCluster.ORDER_PRODUCER, SecureRabbitCluster.ORDER_PRODUCER_PASSWORD,
                SecureRabbitCluster.VHOST_ORDERS);
        try (Connection c = cf.newConnection("task34-producer")) {
            Channel ch = c.createChannel();
            // write-право на orders.exchange есть — publish проходит
            ch.basicPublish(SecureRabbitCluster.ORDERS_EXCHANGE,
                    SecureRabbitCluster.ORDERS_ROUTING_KEY,
                    persistentProps(), "task34-producer-event".getBytes());
            // read-права на очередь нет — consume закрывает канал ACCESS_REFUSED
            assertThatThrownBy(() -> ch.basicConsume(SecureRabbitCluster.ORDERS_QUEUE, true,
                            (tag, d) -> { }, tag -> { }))
                    .satisfies(t -> assertThat(isAccessRefused(t)).isTrue());
        }
    }

    @Test
    @Order(6)
    void rabbit_intruderWithEmptyPermissions_cannotWriteOrRead() throws Exception {
        ConnectionFactory cf = rabbit.connectionFactory(0,
                SecureRabbitCluster.INTRUDER, SecureRabbitCluster.INTRUDER_PASSWORD,
                SecureRabbitCluster.VHOST_ORDERS);
        try (Connection c = cf.newConnection("task34-intruder")) {
            // соединение проходит (пользователь есть, vhost разрешён),
            // но permissions пусты: publish отклонён
            Channel ch = c.createChannel();
            ch.basicPublish(SecureRabbitCluster.ORDERS_EXCHANGE,
                    SecureRabbitCluster.ORDERS_ROUTING_KEY,
                    persistentProps(), "intruder".getBytes());
            Thread.sleep(500); // даём закрытию канала дойти
            assertThatThrownBy(() -> ch.basicQos(1))
                    .as("intruder: write запрещён (ACCESS_REFUSED)")
                    .satisfies(t -> assertThat(isAccessRefused(t)).isTrue());

            Channel ch2 = c.createChannel();
            assertThatThrownBy(() -> ch2.basicConsume(SecureRabbitCluster.ORDERS_QUEUE, true,
                            (tag, d) -> { }, tag -> { }))
                    .as("intruder: read запрещён (ACCESS_REFUSED)")
                    .satisfies(t -> assertThat(isAccessRefused(t)).isTrue());
        }
    }

    // ============================ хелперы ============================

    private static List<Throwable> causeChain(Throwable t) {
        List<Throwable> chain = new ArrayList<>();
        for (Throwable x = t; x != null && !chain.contains(x); x = x.getCause()) {
            chain.add(x);
        }
        return chain;
    }

    private static AMQP.BasicProperties persistentProps() {
        return new AMQP.BasicProperties.Builder()
                .deliveryMode(2)
                .contentType("text/plain")
                .build();
    }

    /** Собирает исключение из пробного соединения (null = соединение прошло). */
    private static Exception probe(java.util.concurrent.Callable<Connection> attempt) {
        try {
            Connection c = attempt.call();
            c.close();
            return null;
        } catch (Exception e) {
            return e;
        }
    }

    /** true, если в цепочке причин — ACCESS_REFUSED (reply code 403). */
    private static boolean isAccessRefused(Throwable e) {
        for (Throwable t = e; t != null; t = t.getCause()) {
            if (t instanceof com.rabbitmq.client.ShutdownSignalException sse) {
                if (sse.getReason() instanceof AMQP.Channel.Close close && close.getReplyCode() == 403) {
                    return true;
                }
                if (sse.getReason() instanceof AMQP.Connection.Close close && close.getReplyCode() == 403) {
                    return true;
                }
            }
            if (t instanceof com.rabbitmq.client.PossibleAuthenticationFailureException) {
                return true;
            }
        }
        return false;
    }

    private static boolean authRefused(Exception e) {
        return e != null && isAccessRefused(e);
    }
}
