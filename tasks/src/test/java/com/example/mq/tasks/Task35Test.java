package com.example.mq.tasks;

import com.example.mq.securitylab.lab.kafka.SecureKafkaCluster;
import com.example.mq.securitylab.lab.rabbit.SecureRabbitCluster;
import com.example.mq.tasks.test.Wait;
import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.ConfirmListener;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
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
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Задача 35: TLS + Fault Tolerance (docs/learning-map.md, P11).
 *
 * <p>«TLS не заменяет отказоустойчивость — он лишь защищает передачу».
 *
 * <p>Инфраструктура (Testcontainers, security-lab test-jar):
 * <ul>
 *   <li><b>SecureKafkaCluster</b>: 3 брокера KRaft (SASL_SSL):
 *       orders/payments RF=3 minISR=2 + survival RF=3 (минимально
 *       возможный) — топик живёт на 2 из 3 нод, даже если третья легла;</li>
 *   <li><b>SecureRabbitCluster</b>: 3 ноды RabbitMQ + QUORUM queue (Raft).</li>
 * </ul>
 *
 * <p>Сценарий A (Kafka RF=3): убить один из трёх брокеров (quorum
 * (n/2)+1 = 2 остаётся) — producer (acks=all, minISR=2) и consumer
 * ПРИБИРАЮТ ВСЁ (no-loss, no-duplicates), данные не теряются.
 *
 * <p>Сценарий B (Quorum Queues): kill одной из трёх нод (мажоритет 2/3
 * жив) — queue (Raft) и сообщения (x-quorum-queue, persistent + confirm)
 * переживают смерть ноды: подтверждённые записи не теряются, после
 * восстановления ноды кластер сходится.
 */
@Disabled("Задача 35 TLS + Fault Tolerance (RF=3, Quorum): включите после выполнения (снять @Disabled — см. docs/learning-prompts.md)")
@Tag("task35")
@EnabledIf("com.example.mq.tasks.test.DockerCondition#isDockerAvailable")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class Task35Test {

    private static final Logger log = LoggerFactory.getLogger(Task35Test.class);

    private static SecureKafkaCluster kafka;
    private static SecureRabbitCluster rabbit;

    @BeforeAll
    void startClusters() throws Exception {
        kafka = new SecureKafkaCluster();
        kafka.start();
        rabbit = new SecureRabbitCluster(3, true);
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

    // ============================ Kafka RF=3 ============================

    @Test
    @Order(1)
    void kafka_r3_singleBrokerDown_publishAndReadContinue_noLoss() throws Exception {
        int victim = 0;
        int survivor = 1;
        String topic = SecureKafkaCluster.SURVIVAL_TOPIC;

        kafka.stopBroker(victim);
        log.info("broker[{}] down — продолжаем работу через survivor[{}]", victim, survivor);

        // 1) Producer: все записи доставляются (minISR=2, quorum 2 из 3)
        Properties p = kafka.producerConfigs(
                SecureKafkaCluster.ADMIN_USER, SecureKafkaCluster.ADMIN_PASSWORD);
        p.put("max.block.ms", "60000");
        List<Long> producedOffsets = new ArrayList<>();
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(p)) {
            for (int i = 0; i < 10; i++) {
                RecordMetadata md = producer.send(new ProducerRecord<>(topic, "task35-k", "m" + i))
                        .get(60, TimeUnit.SECONDS);
                producedOffsets.add(md.offset());
            }
        }
        assertThat(producedOffsets).hasSize(10);

        // 2) Consumer: все 10 записей прочитаны (no-loss), дублей нет (no-duplicates)
        Properties c = kafka.consumerConfigs(
                SecureKafkaCluster.ADMIN_USER, SecureKafkaCluster.ADMIN_PASSWORD,
                "task35-r3-group");
        c.put("session.timeout.ms", "45000");
        c.put("heartbeat.interval.ms", "15000");
        c.put("auto.offset.reset", "earliest");
        c.put("enable.auto.commit", "false");
        List<String> values = new CopyOnWriteArrayList<>();
        try (Consumer<String, String> consumer = new org.apache.kafka.clients.consumer.KafkaConsumer<>(c)) {
            consumer.subscribe(List.of(topic));
            long deadline = System.currentTimeMillis() + 120_000;
            while (values.size() < 10 && System.currentTimeMillis() < deadline) {
                ConsumerRecords<String, String> batch = consumer.poll(Duration.ofSeconds(2));
                for (ConsumerRecord<String, String> r : batch) {
                    values.add(r.value());
                }
            }
        }
        assertThat(values).as("все 10 записей дошли (no-loss)").hasSize(10);
        assertThat(values.stream().distinct().count())
                .as("дублей нет (no-duplicates)").isEqualTo(10);

        // 3) ISR сжался, но не сломался: quorum 2 из 3 жив
        kafka.waitForIsr(topic, 2, Duration.ofSeconds(120));
        log.info("ISR >= 2 (minISR) — quorum жив после убийства broker[{}]", victim);
    }

    // ============================ Rabbit Quorum Queue ============================

    @Test
    @Order(2)
    void rabbit_quorumQueue_killsNodeAndRecovers_noMessageLoss() throws Exception {
        // 1) Publish 5 persistent-сообщений с confirms
        int node = 0;
        ConnectionFactory cf = rabbit.connectionFactory(node,
                SecureRabbitCluster.ORDER_PRODUCER, SecureRabbitCluster.ORDER_PRODUCER_PASSWORD,
                SecureRabbitCluster.VHOST_ORDERS);
        try (Connection c = cf.newConnection("task35-quorum-producer")) {
            Channel ch = c.createChannel();
            ch.confirmSelect();
            BlockingQueue<Boolean> acks = new LinkedBlockingQueue<>();
            ch.addConfirmListener(new ConfirmListener() {
                @Override
                public void handleAck(long deliveryTag, boolean multiple) {
                    acks.add(true);
                }

                @Override
                public void handleNack(long deliveryTag, boolean multiple) {
                    acks.add(false);
                }
            });
            AMQP.BasicProperties persistent = new AMQP.BasicProperties.Builder()
                    .deliveryMode(2)
                    .contentType("text/plain")
                    .build();
            for (int i = 0; i < 5; i++) {
                ch.basicPublish(SecureRabbitCluster.ORDERS_EXCHANGE,
                        SecureRabbitCluster.ORDERS_ROUTING_KEY, persistent,
                        ("quorum-msg-" + i).getBytes());
            }
            // все 5 ack'нуты (majority подтвердила)
            int acked = 0;
            long deadline = System.currentTimeMillis() + 30_000;
            while (acked < 5 && System.currentTimeMillis() < deadline) {
                Boolean a = acks.poll(1, TimeUnit.SECONDS);
                if (a == null) continue;
                assertThat(a).as("каждое сообщение подтверждено").isTrue();
                acked++;
            }
        }

        // 2) Kill одной из трёх нод (мажоритет 2/3 жив) — queue переживает
        rabbit.node(1).stop();
        log.info("rabbit node[1] down — quorum queue должен пережить");

        // 3) Queue по-прежнему доступна (через живую ноду)
        ConnectionFactory cfLive = rabbit.connectionFactory(0,
                SecureRabbitCluster.ORDER_PRODUCER, SecureRabbitCluster.ORDER_PRODUCER_PASSWORD,
                SecureRabbitCluster.VHOST_ORDERS);
        try (Connection c = cfLive.newConnection("task35-quorum-check")) {
            Channel ch = c.createChannel();
            long queued = ch.messageCount(SecureRabbitCluster.ORDERS_QUEUE);
            assertThat(queued)
                    .as("сообщения в quorum queue не потеряны (переживают kill ноды)").isEqualTo(5);
        }

        // 4) Восстановление ноды: кластер сходится, queue снова на всех трёх
        rabbit.node(1).startAfterStop();
        log.info("rabbit node[1] вернулась — проверяем сходимость");
        // rejoin + синхронизация реплик (quorum queue: по одной на каждом узле)
        Wait.untilTrue(Duration.ofMinutes(3), Duration.ofSeconds(2),
                () -> nodesHostingQueue().equals(Set.of("rmq-0", "rmq-1", "rmq-2")),
                "quorum queue после восстановления должна снова быть на всех 3 нодах — факт: %s",
                nodesHostingQueue());
        assertThat(nodesHostingQueue())
                .as("queue вернулась на все 3 ноды")
                .isEqualTo(Set.of("rmq-0", "rmq-1", "rmq-2"));
    }

    private java.util.Set<String> nodesHostingQueue() {
        return new java.util.HashSet<>(rabbit.nodesHostingQueue(
                SecureRabbitCluster.VHOST_ORDERS, SecureRabbitCluster.ORDERS_QUEUE));
    }
}
