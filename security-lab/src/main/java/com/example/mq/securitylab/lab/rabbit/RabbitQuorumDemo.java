package com.example.mq.securitylab.lab.rabbit;

import com.example.mq.securitylab.SecurityProperties;
import com.example.mq.securitylab.lab.SecurityConstants;
import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.stereotype.Component;

import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;

/**
 * Сценарий {@code rabbit-quorum} (standalone против 3-узлового кластера из
 * compose-профиля {@code security}: rabbitmq-secure-1/2/3).
 *
 * <ol>
 *   <li>Quorum queue {@code orders.events.q} держит реплики на всех трёх
 *       узлах (Raft, initial-group-size=3);</li>
 *   <li>Publisher confirms: {@code confirmSelect()} + {@code waitForConfirms()}
 *       — каждая из 5 publish'ей подтверждена брокером;</li>
 *   <li>Останавливаем узел rmq-2 ({@code docker compose stop
 *       rabbitmq-secure-2}) — кворум 2/3 держится;</li>
 *   <li>Ещё 5 publish'ей — confirms продолжают приходить (запись идёт
 *       через majority оставшихся узлов);</li>
 *   <li>Consumer получает ВСЕ 10 сообщений — подтверждённые сообщения
 *       не потерялись при падении узла;</li>
 *   <li>Запускаем rmq-2 обратно — узел rejoins кластер.</li>
 * </ol>
 *
 * <p>Сравнение с classic queue (этап 4): там данные лежали на ОДНОМ узле —
 * его падение означало потерю ещё не распознанных сообщений. Quorum queue
 * хранит мажоритет копий и переживает потерю любого одного узла.
 */
@Component
public class RabbitQuorumDemo implements ApplicationRunner {

    private static final Logger log = LoggerFactory.getLogger(RabbitQuorumDemo.class);
    private static final int BATCH = 5;
    private static final String NODE2 = "rabbitmq-secure-2";

    private final SecurityProperties props;
    private final HttpClient http = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(5)).build();

    public RabbitQuorumDemo(SecurityProperties props) {
        this.props = props;
    }

    @Override
    public void run(ApplicationArguments args) {
        if (!"rabbit-quorum".equals(props.scenario())) {
            return;
        }
        try {
            run();
        } catch (Exception e) {
            log.error("rabbit-quorum: сценарий завершился ошибкой", e);
            System.exit(2);
        }
        System.exit(0);
    }

    private void run() throws Exception {
        log.info("=== Этап 15: RabbitMQ — quorum queue + publisher confirms + падение узла ===");
        String host = props.rabbit().host();
        int port = props.rabbit().amqpsPort();
        String truststore = props.certs().truststorePath();

        log.info("[1] Реплики quorum queue orders.events.q (ожидаем 3 узла)");
        List<String> replicas = queueReplicas();
        log.info("    replicas: {}", replicas);
        assertTrue(replicas.size() == 3, "ожидаем 3 реплики, видим " + replicas.size());

        log.info("[2] Publisher confirms: публикуем {} сообщений (confirmSelect + waitForConfirms)", BATCH);
        int confirmed = publishWithConfirms(host, port, truststore, BATCH, "A");
        log.info("    подтверждено брокером: {}/{}", confirmed, BATCH);
        assertTrue(confirmed == BATCH, "не все publish'и подтверждены");

        log.info("[3] Останавливаем узел rmq-2: docker compose stop {}", NODE2);
        runCompose("stop");
        sleep(3000);
        List<String> replicasAfterStop = queueReplicas();
        log.info("    узлы, где реплики ещё видны через Management: {}", replicasAfterStop);

        log.info("[4] Узел rmq-2 мёртв, но кворум 2/3 жив: ещё {} publish'ей — confirms должны прийти", BATCH);
        int confirmedWhileDown = publishWithConfirms(host, port, truststore, BATCH, "B");
        log.info("    подтверждено при мёртвом узле: {}/{}", confirmedWhileDown, BATCH);
        assertTrue(confirmedWhileDown == BATCH, "confirms перестали приходить при падении узла!");

        log.info("[5] Consumer получает все {} подтверждённых сообщения", 2 * BATCH);
        int received = consumeAll(host, port, truststore, 2 * BATCH);
        assertTrue(received == 2 * BATCH, "потеряны сообщения: получено " + received + " из " + (2 * BATCH));
        log.info("    получено: {}/{} — подтверждённые сообщения не потеряны", received, 2 * BATCH);

        log.info("[6] Возвращаем узел: docker compose start {}", NODE2);
        runCompose("start");
        sleep(5000);
        List<String> replicasFinal = queueReplicas();
        log.info("    replicas после rejoin: {}", replicasFinal);
        assertTrue(replicasFinal.size() == 3, "rmq-2 не вернул реплику (видно " + replicasFinal.size() + ")");

        log.info("=== rabbit-quorum: все проверки пройдены ===");
    }

    // ============================ хелперы ============================

    /**
     * Публикация N persistent-сообщений через channel с publisher confirms.
     * Возвращает количество подтверждённых (broker confirm = доставка в
     * очередь + (для quorum queue) приём в Raft-группу).
     */
    private int publishWithConfirms(String host, int port, String truststore, int n, String batchTag)
            throws Exception {
        int confirmed = 0;
        try (Connection c = factory(host, port, truststore,
                SecurityConstants.ORDER_PRODUCER, SecurityConstants.ORDER_PRODUCER_PASSWORD,
                SecurityConstants.VHOST_ORDERS).newConnection("quorum-producer")) {
            Channel ch = c.createChannel();
            ch.confirmSelect();
            for (int i = 0; i < n; i++) {
                ch.basicPublish(SecurityConstants.ORDERS_EXCHANGE, SecurityConstants.ORDERS_ROUTING_KEY,
                        persistentProps(), ("quorum-" + batchTag + "-" + i).getBytes(StandardCharsets.UTF_8));
                if (ch.waitForConfirms()) {
                    confirmed++;
                } else {
                    log.error("    nack: сообщение {}-{} не подтверждено", batchTag, i);
                }
            }
            ch.close();
        }
        return confirmed;
    }

    /** Чтение всех сообщений (autoAck), дождёмся expected или 30s. */
    private int consumeAll(String host, int port, String truststore, int expected) throws Exception {
        CountDownLatch latch = new CountDownLatch(expected);
        List<String> got = new ArrayList<>();
        try (Connection c = factory(host, port, truststore,
                SecurityConstants.ORDER_CONSUMER, SecurityConstants.ORDER_CONSUMER_PASSWORD,
                SecurityConstants.VHOST_ORDERS).newConnection("quorum-consumer")) {
            Channel ch = c.createChannel();
            ch.basicConsume(SecurityConstants.ORDERS_QUEUE, true,
                    (tag, d) -> {
                        synchronized (got) {
                            got.add(new String(d.getBody(), StandardCharsets.UTF_8));
                        }
                        latch.countDown();
                    },
                    tag -> {
                    });
            latch.await(30, TimeUnit.SECONDS);
            ch.close();
        }
        return got.size();
    }

    /** Management API: список узлов-реплик quorum queue. */
    private List<String> queueReplicas() throws Exception {
        String url = "http://%s:%d/api/queues/%s/%s"
                .formatted(props.rabbit().host(), props.rabbit().mgmtPort(),
                        SecurityConstants.VHOST_ORDERS, SecurityConstants.ORDERS_QUEUE);
        HttpResponse<String> resp = http.send(managementRequest(url), HttpResponse.BodyHandlers.ofString());
        if (resp.statusCode() != 200) {
            throw new IllegalStateException("Management API " + url + " -> HTTP " + resp.statusCode());
        }
        var node = new com.fasterxml.jackson.databind.ObjectMapper().readTree(resp.body());
        List<String> result = new ArrayList<>();
        if (node.has("replicas")) {
            node.get("replicas").forEach(r -> result.add(r.path("name").asText()));
        } else if (node.has("node")) {
            result.add(node.get("node").asText());
        }
        return result;
    }

    private HttpRequest managementRequest(String url) {
        return HttpRequest.newBuilder()
                .uri(URI.create(url))
                .header("Authorization", basicAuth(
                        SecurityConstants.ADMIN_USER, SecurityConstants.ADMIN_PASSWORD))
                .timeout(Duration.ofSeconds(10))
                .GET()
                .build();
    }

    private static String basicAuth(String user, String password) {
        return "Basic " + Base64.getEncoder().encodeToString(
                (user + ":" + password).getBytes(StandardCharsets.UTF_8));
    }

    /** docker compose <stop|start> rabbitmq-secure-2 (из корня репозитория). */
    private void runCompose(String action) throws Exception {
        Process p = new ProcessBuilder("docker", "compose", action, NODE2)
                .redirectErrorStream(true).start();
        String out = new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8).trim();
        int code = p.waitFor();
        if (code != 0) {
            throw new IllegalStateException(
                    "docker compose " + action + " " + NODE2 + " завершился с кодом " + code + ":\n" + out
                            + "\nВыполните команду вручную из корня репозитория и повторите сценарий.");
        }
        log.info("    {}", out.lines().findFirst().orElse("ok"));
    }

    private ConnectionFactory factory(String host, int port, String truststore,
                                      String user, String pass, String vhost) throws Exception {
        KeyStore ks = KeyStore.getInstance("PKCS12");
        try (InputStream in = Files.newInputStream(Path.of(truststore))) {
            ks.load(in, "changeit".toCharArray());
        }
        TrustManagerFactory tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        tmf.init(ks);
        SSLContext ctx = SSLContext.getInstance("TLS");
        ctx.init(null, tmf.getTrustManagers(), null);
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

    private static void assertTrue(boolean condition, String message) {
        if (!condition) {
            throw new IllegalStateException("ПРОВЕРКА ПРОВАЛЕНА: " + message);
        }
        log.info("    OK");
    }

    /** persistent (deliveryMode=2) свойства сообщений. */
    private static AMQP.BasicProperties persistentProps() {
        return new AMQP.BasicProperties.Builder()
                .deliveryMode(2)
                .contentType("text/plain")
                .build();
    }

    private static void sleep(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
