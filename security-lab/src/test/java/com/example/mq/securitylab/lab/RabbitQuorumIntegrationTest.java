package com.example.mq.securitylab.lab;

import com.example.mq.securitylab.lab.rabbit.SecureRabbitCluster;
import com.example.mq.securitylab.test.DockerCondition;
import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.TestMethodOrder;

import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Этап 15: quorum queue RabbitMQ (Testcontainers, 3 узла).
 *
 * <p>Quorum queue (Raft-репликация) против classic queue:
 * <ul>
 *   <li>реплика на каждом узле группы (initial-group-size=3);</li>
 *   <li>publisher confirms: confirm = сообщение принято Raft-группой;</li>
 *   <li>потеря одного узла: кворум 2/3 держится, confirms продолжают
 *       приходить, подтверждённые сообщения не теряются;</li>
 *   <li>резолюция узла: rejoin кластера, реплика догоняет.</li>
 * </ul>
 *
 * <p>Запуск: {@code mvn -pl security-lab verify}. Без Docker — skip.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
public class RabbitQuorumIntegrationTest {

    private static final int BATCH = 5;
    private static SecureRabbitCluster cluster;

    @BeforeAll
    void startCluster() throws Exception {
        Assumptions.assumeTrue(DockerCondition.isDockerAvailable(),
                "Docker недоступен — security-lab IT пропущены");
        cluster = new SecureRabbitCluster(3, true);
        cluster.start();
    }

    @AfterAll
    void stopCluster() {
        if (cluster != null) {
            cluster.close();
        }
    }

    @Test
    @Order(1)
    void quorumQueueHasReplicasOnAllNodes() {
        List<String> nodes = cluster.nodesHostingQueue(
                SecureRabbitCluster.VHOST_ORDERS, SecureRabbitCluster.ORDERS_QUEUE);
        assertThat(nodes).as("quorum queue держит реплики на всех 3 узлах")
                .hasSize(3)
                .contains("rmq-1", "rmq-2", "rmq-3");
    }

    @Test
    @Order(2)
    void publisherConfirmsDeliveredToRaftGroup() throws Exception {
        int confirmed = publishWithConfirms(BATCH);
        assertThat(confirmed).as("каждый persistent publish подтверждён брокером")
                .isEqualTo(BATCH);
    }

    @Test
    @Order(3)
    void confirmedMessagesSurviveNodeShutdown() throws Exception {
        // Убиваем второй узел (docker stop)
        cluster.node(1).stop();
        Thread.sleep(3000);

        // Кворум 2/3 жив: confirms продолжают приходить
        int confirmedWhileDown = publishWithConfirms(BATCH);
        assertThat(confirmedWhileDown)
                .as("publisher confirms приходят при мёртвом узле")
                .isEqualTo(BATCH);

        // Все 10 подтверждённых сообщений (5 до + 5 во время) доступны
        int received = consumeAll(2 * BATCH);
        assertThat(received)
                .as("подтверждённые сообщения не потеряны при падении узла")
                .isEqualTo(2 * BATCH);

        // Возвращаем узел и ждём, пока реплика появится снова
        cluster.node(1).startAfterStop();
        waitForReplicas(3);
        List<String> nodes = cluster.nodesHostingQueue(
                SecureRabbitCluster.VHOST_ORDERS, SecureRabbitCluster.ORDERS_QUEUE);
        assertThat(nodes).as("rmq-2 вернул реплику после rejoin").hasSize(3);
    }

    // ---------- хелперы ----------

    private int publishWithConfirms(int n) throws Exception {
        int confirmed = 0;
        ConnectionFactory cf = cluster.connectionFactory(0,
                SecureRabbitCluster.ORDER_PRODUCER, SecureRabbitCluster.ORDER_PRODUCER_PASSWORD,
                SecureRabbitCluster.VHOST_ORDERS);
        try (Connection c = cf.newConnection("quorum-producer")) {
            Channel ch = c.createChannel();
            ch.confirmSelect();
            for (int i = 0; i < n; i++) {
                ch.basicPublish(SecureRabbitCluster.ORDERS_EXCHANGE,
                        SecureRabbitCluster.ORDERS_ROUTING_KEY,
                        persistentProps(),
                        ("quorum-" + i).getBytes());
                if (ch.waitForConfirms()) {
                    confirmed++;
                } else {
                    throw new IllegalStateException("nack: брокер не подтвердил publish " + i);
                }
            }
            ch.close();
        }
        return confirmed;
    }

    private int consumeAll(int expected) throws Exception {
        CountDownLatch latch = new CountDownLatch(expected);
        java.util.List<String> got = new java.util.ArrayList<>();
        ConnectionFactory cf = cluster.connectionFactory(0,
                SecureRabbitCluster.ORDER_CONSUMER, SecureRabbitCluster.ORDER_CONSUMER_PASSWORD,
                SecureRabbitCluster.VHOST_ORDERS);
        try (Connection c = cf.newConnection("quorum-consumer")) {
            Channel ch = c.createChannel();
            ch.basicConsume(SecureRabbitCluster.ORDERS_QUEUE, true, (tag, d) -> {
                synchronized (got) {
                    got.add(new String(d.getBody()));
                }
                latch.countDown();
            }, tag -> {
            });
            latch.await(30, TimeUnit.SECONDS);
            ch.close();
        }
        return got.size();
    }

    /** persistent (deliveryMode=2) свойства сообщений. */
    private static AMQP.BasicProperties persistentProps() {
        return new AMQP.BasicProperties.Builder()
                .deliveryMode(2)
                .contentType("text/plain")
                .build();
    }

    private void waitForReplicas(int expected) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 120_000;
        while (System.currentTimeMillis() < deadline) {
            if (cluster.nodesHostingQueue(
                    SecureRabbitCluster.VHOST_ORDERS, SecureRabbitCluster.ORDERS_QUEUE).size() >= expected) {
                return;
            }
            Thread.sleep(2000);
        }
        throw new IllegalStateException(
                "quorum queue не восстановил " + expected + " реплик за 120s");
    }
}
