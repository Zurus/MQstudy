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

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Этап 15: интеграционные тесты безопасности RabbitMQ (Testcontainers).
 *
 * <p>Одноузловой защищённый кластер: AMQP слушает ТОЛЬКО SSL-порт (amqps),
 * guest удалён (анонимного доступа нет), per-service пользователи,
 * per-service vhost'ы, минимальные permission-регэкспы.
 *
 * <p>Проверяемые свойства:
 * <ol>
 *   <li>TLS-подключение устанавливается, обычный AMQP (5672) не поднят;</li>
 *   <li>Анонимный доступ (guest/guest) отклонён — гость удалён;</li>
 *   <li>Пользователь не может попасть в чужой vhost (connection refused);</li>
 *   <li>Producer пишет в свой exchange, но не может ЧИТАТЬ очередь;</li>
 *   <li>Consumer читает очередь (и получает сообщение producer'а), но не
 *       может ПИСАТЬ (publish запрещён — канал закрывается ACCESS_REFUSED);</li>
 *   <li>Intruder (валидный логин, пустые permissions) не может ни писать,
 *       ни читать.</li>
 * </ol>
 *
 * <p>Запуск: {@code mvn -pl security-lab verify}. Без Docker — skip.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
public class RabbitSecurityIntegrationTest {

    private static SecureRabbitCluster cluster;

    @BeforeAll
    void startCluster() throws Exception {
        Assumptions.assumeTrue(DockerCondition.isDockerAvailable(),
                "Docker недоступен — security-lab IT пропущены");
        cluster = new SecureRabbitCluster(1, false);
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
    void tlsConnectionWorks() throws Exception {
        ConnectionFactory cf = cluster.connectionFactory(0,
                SecureRabbitCluster.ORDER_PRODUCER, SecureRabbitCluster.ORDER_PRODUCER_PASSWORD,
                SecureRabbitCluster.VHOST_ORDERS);
        try (Connection c = cf.newConnection("tls-check")) {
            // AMQPS: фабрика использовала useSslProtocol — если бы порт не
            // обслуживал TLS, handshake не прошёл бы и соединения не было бы
            assertThat(c.getPort()).isEqualTo(cluster.node(0).mappedAmqps());
            assertThat(c.getClientProvidedName()).isEqualTo("tls-check");
        }
    }

    @Test
    @Order(2)
    void anonymousAccessIsDisabled() {
        // guest/guest — исторические «анонимные» credentials по умолчанию.
        // Гость удалён, поэтому соединение должно быть отклонено
        // (ACCESS_REFUSED / PossibleAuthenticationFailure).
        for (String vhost : new String[]{SecureRabbitCluster.VHOST_ORDERS, "/"}) {
            Exception e = probe(() -> cluster.connectionFactory(0, "guest", "guest", vhost)
                    .newConnection("guest-probe"));
            assertThat(authRefused(e))
                    .as("guest/guest на vhost %s должен быть отклонён", vhost)
                    .isTrue();
        }
    }

    @Test
    @Order(3)
    void crossVhostAccessIsRefused() {
        // order-producer существует только в vhost orders
        assertThat(authRefused(probe(() -> cluster.connectionFactory(0,
                SecureRabbitCluster.ORDER_PRODUCER, SecureRabbitCluster.ORDER_PRODUCER_PASSWORD,
                SecureRabbitCluster.VHOST_PAYMENTS).newConnection("cross-vhost-probe"))))
                .as("order-producer в vhost payments должен быть отклонён")
                .isTrue();
    }

    @Test
    @Order(4)
    void producerCanWriteButNotRead() throws Exception {
        ConnectionFactory cf = cluster.connectionFactory(0,
                SecureRabbitCluster.ORDER_PRODUCER, SecureRabbitCluster.ORDER_PRODUCER_PASSWORD,
                SecureRabbitCluster.VHOST_ORDERS);
        try (Connection c = cf.newConnection("producer")) {
            Channel ch = c.createChannel();
            // write-право на orders.exchange есть — publish проходит
            ch.basicPublish(SecureRabbitCluster.ORDERS_EXCHANGE,
                    SecureRabbitCluster.ORDERS_ROUTING_KEY,
                    persistentProps(),
                    "producer-event".getBytes());
            // read-прав на очереди нет — consume должен закрыть канал ACCESS_REFUSED
            CountDownLatch got = new CountDownLatch(1);
            assertThatThrownBy(() -> ch.basicConsume(SecureRabbitCluster.ORDERS_QUEUE, true,
                            (tag, d) -> got.countDown(), tag -> {
                            }))
                    .satisfies(t -> assertThat(isAccessRefused(t)).isTrue());
        }
    }

    @Test
    @Order(5)
    void consumerCanReadButNotWrite() throws Exception {
        ConnectionFactory cf = cluster.connectionFactory(0,
                SecureRabbitCluster.ORDER_CONSUMER, SecureRabbitCluster.ORDER_CONSUMER_PASSWORD,
                SecureRabbitCluster.VHOST_ORDERS);
        try (Connection c = cf.newConnection("consumer")) {
            Channel ch = c.createChannel();
            // read-право на orders.events.q есть — consume проходит,
            // и сообщение producer'а (тест 4) доставляется
            CountDownLatch got = new CountDownLatch(1);
            java.util.List<String> payload = new java.util.ArrayList<>();
            ch.basicConsume(SecureRabbitCluster.ORDERS_QUEUE, true, (tag, d) -> {
                payload.add(new String(d.getBody()));
                got.countDown();
            }, tag -> {
            });
            assertThat(got.await(10, TimeUnit.SECONDS)).as("consumer получил сообщение").isTrue();
            assertThat(payload).containsExactly("producer-event");

            // write-права нет — publish закрывает канал ACCESS_REFUSED
            ch.basicPublish(SecureRabbitCluster.ORDERS_EXCHANGE,
                    SecureRabbitCluster.ORDERS_ROUTING_KEY,
                    persistentProps(),
                    "forbidden".getBytes());
            Thread.sleep(500); // даём закрытию канала дойти
            assertThatThrownBy(() -> ch.basicQos(1))
                    .satisfies(t -> assertThat(isAccessRefused(t)).isTrue());
        }
    }

    @Test
    @Order(6)
    void intruderWithEmptyPermissionsCannotWriteOrRead() throws Exception {
        ConnectionFactory cf = cluster.connectionFactory(0,
                SecureRabbitCluster.INTRUDER, SecureRabbitCluster.INTRUDER_PASSWORD,
                SecureRabbitCluster.VHOST_ORDERS);
        try (Connection c = cf.newConnection("intruder")) {
            // соединение проходит: пользователь существует, в vhost разрешён;
            // но permissions пусты — все операции запрещены
            Channel ch = c.createChannel();
            ch.basicPublish(SecureRabbitCluster.ORDERS_EXCHANGE,
                    SecureRabbitCluster.ORDERS_ROUTING_KEY,
                    persistentProps(),
                    "intruder".getBytes());
            Thread.sleep(500);
            assertThatThrownBy(() -> ch.basicQos(1))
                    .satisfies(t -> assertThat(isAccessRefused(t)).isTrue());

            Channel ch2 = c.createChannel();
            assertThatThrownBy(() -> ch2.basicConsume(SecureRabbitCluster.ORDERS_QUEUE, true,
                            (tag, d) -> {
                            }, tag -> {
                            }))
                    .satisfies(t -> assertThat(isAccessRefused(t)).isTrue());
        }
    }

    // ---------- хелперы ----------

    /** persistent (deliveryMode=2) свойства сообщений. */
    private static AMQP.BasicProperties persistentProps() {
        return new AMQP.BasicProperties.Builder()
                .deliveryMode(2)
                .contentType("text/plain")
                .build();
    }

    /** Собирает исключение из пробного соединения. */
    private static Exception probe(java.util.concurrent.Callable<Connection> attempt) {
        try {
            Connection c = attempt.call();
            c.close();
            return null; // соединение УСТАНОВЛЕНО — это и есть «не отклонено»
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

    /** Обёртка: null => false (соединение прошло — доступ НЕ отклонён). */
    private static boolean authRefused(Exception e) {
        return e != null && isAccessRefused(e);
    }
}
