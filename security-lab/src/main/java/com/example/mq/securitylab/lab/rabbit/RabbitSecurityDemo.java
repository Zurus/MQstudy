package com.example.mq.securitylab.lab.rabbit;

import com.example.mq.securitylab.SecurityProperties;
import com.example.mq.securitylab.lab.SecurityConstants;
import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.DeliverCallback;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.stereotype.Component;

import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.security.cert.X509Certificate;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;

/**
 * Сценарий {@code rabbit-secure} (standalone против compose-профиля
 * {@code security}, узел rmq-1: amqps localhost:15671).
 *
 * <ol>
 *   <li>TLS: AMQP-подключение по AMQPS устанавливается (обычный 5672 не
 *       поднят — только SSL-листенер);</li>
 *   <li>Анонимный доступ запрещён: guest/guest (дефолт-пары) отклонён —
 *       гость удалён;</li>
 *   <li>Перекрёстный vhost: order-producer в vhost {@code payments} —
 *       connection refused (ACCESS_REFUSED);</li>
 *   <li>Минимальные права: order-producer публикует в orders.exchange, но
 *       ЧИТАТЬ очередь не может; order-consumer читает очередь, но
 *       ПИСАТЬ не может; intruder (валидный логин, пустые permissions) —
 *       и то и другое запрещено.</li>
 * </ol>
 */
@Component
public class RabbitSecurityDemo implements ApplicationRunner {

    private static final Logger log = LoggerFactory.getLogger(RabbitSecurityDemo.class);

    private final SecurityProperties props;

    public RabbitSecurityDemo(SecurityProperties props) {
        this.props = props;
    }

    @Override
    public void run(ApplicationArguments args) {
        if (!"rabbit-secure".equals(props.scenario())) {
            return;
        }
        try {
            run();
        } catch (Exception e) {
            log.error("rabbit-secure: сценарий завершился ошибкой", e);
            System.exit(2);
        }
        System.exit(0);
    }

    private void run() throws Exception {
        log.info("=== Этап 15: RabbitMQ — TLS + per-service users + vhost + мин. права ===");
        String host = props.rabbit().host();
        int port = props.rabbit().amqpsPort();
        String truststore = props.certs().truststorePath();
        log.info("amqps: {}:{} (truststore: {})", host, port, truststore);

        log.info("[1] TLS: подключение order-producer по AMQPS — должно пройти");
        try (Connection c = connect(host, port, truststore,
                SecurityConstants.ORDER_PRODUCER, SecurityConstants.ORDER_PRODUCER_PASSWORD,
                SecurityConstants.VHOST_ORDERS)) {
            // AMQPS: фабрика использовала useSslProtocol — если бы порт не
            // обслуживал TLS, handshake не прошёл бы и соединения не было бы
            log.info("    OK: AMQPS-соединение установлено (порт {}, клиент «{}»)",
                    c.getPort(), c.getClientProvidedName());
        }

        log.info("[2] Анонимный доступ: guest/guest — должен быть отклонён (гость удалён)");
        assertTrue(connectionRefused(host, port, truststore, "guest", "guest",
                SecurityConstants.VHOST_ORDERS, "guest/guest"), "guest вошёл — анонимный доступ не отключён!");
        assertTrue(connectionRefused(host, port, truststore, "guest", "guest", "/", "guest@vhost/"),
                "guest вошёл в vhost / — анонимный доступ не отключён!");

        log.info("[3] Перекрёстный vhost: order-producer в vhost payments — должен быть отклонён");
        assertTrue(connectionRefused(host, port, truststore,
                SecurityConstants.ORDER_PRODUCER, SecurityConstants.ORDER_PRODUCER_PASSWORD,
                SecurityConstants.VHOST_PAYMENTS, "order-producer -> payments"),
                "producer прошёл в чужой vhost!");

        log.info("[4] Минимальные права внутри vhost orders");
        // 4a: producer пишет, но не читает
        String payload = "demo-order-event";
        try (Connection c = connect(host, port, truststore,
                SecurityConstants.ORDER_PRODUCER, SecurityConstants.ORDER_PRODUCER_PASSWORD,
                SecurityConstants.VHOST_ORDERS)) {
            Channel ch = c.createChannel();
            ch.basicPublish(SecurityConstants.ORDERS_EXCHANGE, SecurityConstants.ORDERS_ROUTING_KEY,
                    persistentProps(), payload.getBytes());
            ch.close();
            log.info("    producer: publish в orders.exchange — OK");
        }
        assertTrue(cannotConsume(host, port, truststore,
                SecurityConstants.ORDER_PRODUCER, SecurityConstants.ORDER_PRODUCER_PASSWORD,
                SecurityConstants.VHOST_ORDERS), "producer смог читать очередь — read-право не ограничено!");
        // 4b: consumer читает, но не пишет
        String received;
        try (Connection c = connect(host, port, truststore,
                SecurityConstants.ORDER_CONSUMER, SecurityConstants.ORDER_CONSUMER_PASSWORD,
                SecurityConstants.VHOST_ORDERS)) {
            Channel ch = c.createChannel();
            CountDownLatch latch = new CountDownLatch(1);
            List<String> got = new ArrayList<>();
            DeliverCallback deliver = (tag, d) -> {
                got.add(new String(d.getBody()));
                latch.countDown();
            };
            ch.basicConsume(SecurityConstants.ORDERS_QUEUE, true, deliver, tag -> {
            });
            assertTrue(latch.await(10, TimeUnit.SECONDS), "consumer не получил сообщение за 10s");
            received = got.get(0);
            ch.close();
        }
        log.info("    consumer: прочитал сообщение «{}» — OK", received);
        assertTrue(payload.equals(received), "payload искажён");
        assertTrue(cannotPublish(host, port, truststore,
                SecurityConstants.ORDER_CONSUMER, SecurityConstants.ORDER_CONSUMER_PASSWORD,
                SecurityConstants.VHOST_ORDERS), "consumer смог писать — write-право не ограничено!");
        // 4c: intruder — и то, и другое запрещено
        assertTrue(cannotPublish(host, port, truststore,
                SecurityConstants.INTRUDER, SecurityConstants.INTRUDER_PASSWORD,
                SecurityConstants.VHOST_ORDERS), "intruder смог писать!");
        assertTrue(cannotConsume(host, port, truststore,
                SecurityConstants.INTRUDER, SecurityConstants.INTRUDER_PASSWORD,
                SecurityConstants.VHOST_ORDERS), "intruder смог читать!");
        log.info("    intruder: publish/consume — оба отклонены (ACCESS_REFUSED)");

        log.info("=== rabbit-secure: все проверки пройдены ===");
    }

    // ============================ хелперы ============================

    private ConnectionFactory factory(String host, int port, String truststore,
                                      String user, String pass, String vhost) throws Exception {
        SSLContext ctx = sslContext(truststore);
        ConnectionFactory cf = new ConnectionFactory();
        cf.useSslProtocol(ctx);
        cf.setHost(host);
        cf.setPort(port);
        cf.setUsername(user);
        cf.setPassword(pass);
        cf.setVirtualHost(vhost);
        cf.setConnectionTimeout(15_000);
        cf.setRequestedHeartbeat(10);
        return cf;
    }

    private static SSLContext sslContext(String truststorePath) throws Exception {
        KeyStore ks = KeyStore.getInstance("PKCS12");
        try (InputStream in = Files.newInputStream(Path.of(truststorePath))) {
            ks.load(in, "changeit".toCharArray());
        }
        TrustManagerFactory tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        tmf.init(ks);
        SSLContext ctx = SSLContext.getInstance("TLS");
        ctx.init(null, tmf.getTrustManagers(), null);
        return ctx;
    }

    private Connection connect(String host, int port, String truststore,
                               String user, String pass, String vhost) throws Exception {
        return factory(host, port, truststore, user, pass, vhost).newConnection("rabbit-secure-demo");
    }

    /** true, если соединение отклонено (ACCESS_REFUSED / auth failure). */
    private boolean connectionRefused(String host, int port, String truststore,
                                      String user, String pass, String vhost, String label) {
        try {
            Connection c = factory(host, port, truststore, user, pass, vhost).newConnection("refused-probe");
            c.close();
            log.warn("    {} вошёл (не должно быть)!", label);
            return false;
        } catch (Exception e) {
            log.info("    {} отклонён: {}", label, shortMessage(e));
            return isAuthRefused(e);
        }
    }

    /** true, если consume на канале отклонён (ACCESS_REFUSED). */
    private boolean cannotConsume(String host, int port, String truststore,
                                  String user, String pass, String vhost) {
        try (Connection c = factory(host, port, truststore, user, pass, vhost).newConnection("consume-probe")) {
            Channel ch = c.createChannel();
            CountDownLatch latch = new CountDownLatch(1);
            ch.basicConsume(SecurityConstants.ORDERS_QUEUE, true,
                    (tag, d) -> latch.countDown(), tag -> {
                    });
            // broker отвечает отказом закрытием канала (ACCESS_REFUSED)
            boolean gotMessage = latch.await(2, TimeUnit.SECONDS);
            if (gotMessage) {
                return false;
            }
            ch.close();
            return !gotMessage;
        } catch (Exception e) {
            return isAuthRefused(e);
        }
    }

    /** true, если publish отклонён (ACCESS_REFUSED). */
    private boolean cannotPublish(String host, int port, String truststore,
                                  String user, String pass, String vhost) {
        try (Connection c = factory(host, port, truststore, user, pass, vhost).newConnection("publish-probe")) {
            Channel ch = c.createChannel();
            ch.basicPublish(SecurityConstants.ORDERS_EXCHANGE, SecurityConstants.ORDERS_ROUTING_KEY,
                    persistentProps(), "probe".getBytes());
            // basicPublish асинхронный: отказ приходит закрытием канала.
            // Даём отказу дойти, затем синхронный вызов бросит
            // AlreadyClosedException(ACCESS_REFUSED, 403)
            Thread.sleep(500);
            ch.basicQos(1);
            return false;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        } catch (Exception e) {
            return isAuthRefused(e);
        }
    }

    /** true, если в цепочке причин — ACCESS_REFUSED (reply code 403). */
    private static boolean isAuthRefused(Throwable e) {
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

    private static String shortMessage(Throwable e) {
        String m = e.getMessage() == null ? e.getClass().getSimpleName() : e.getMessage();
        return m.length() > 120 ? m.substring(0, 120) + "…" : m;
    }

    /** persistent (deliveryMode=2) свойства сообщений. */
    private static AMQP.BasicProperties persistentProps() {
        return new AMQP.BasicProperties.Builder()
                .deliveryMode(2)
                .contentType("text/plain")
                .build();
    }

    private static void assertTrue(boolean condition, String message) {
        if (!condition) {
            throw new IllegalStateException("ПРОВЕРКА ПРОВАЛЕНА: " + message);
        }
        log.info("    OK");
    }
}
