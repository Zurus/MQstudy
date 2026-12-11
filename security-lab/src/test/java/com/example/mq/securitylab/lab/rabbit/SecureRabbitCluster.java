package com.example.mq.securitylab.lab.rabbit;

import com.example.mq.securitylab.lab.SecurityConstants;
import com.example.mq.securitylab.lab.certs.TlsKit;
import com.rabbitmq.client.ConnectionFactory;
import org.testcontainers.containers.Container.ExecResult;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.MountableFile;

import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import javax.net.ssl.SSLContext;

/**
 * Этап 15: защищённый RabbitMQ-кластер (1 или 3 узла).
 *
 * <h3>Модель безопасности</h3>
 * <ul>
 *   <li><b>Шифрование</b> — AMQP слушает ТОЛЬКО {@code listeners.ssl.default = 5671}
 *       (amqps): обычный TCP 5672 не поднимается вообще. Сертификат —
 *       серверный с SAN (localhost + rmq-N), CA — из {@link TlsKit};
 *       {@code verify_peer};</li>
 *   <li><b>Аутентификация</b> — только именованные пользователи
 *       (per-service): {@code order-producer}, {@code order-consumer},
 *       {@code payment-consumer}, {@code intruder} + служебный
 *       {@code bootstrap-admin} (для управления через Management API).
 *       Гость по умолчанию (guest) УДАЛЯЕТСЯ, поэтому «анонимного»
 *       доступа (guest/guest, пустые credentials) нет;</li>
 *   <li><b>Авторизация</b> — per-service vhost'ы + минимальные
 *       permission-регэкспы (configure/write/read):
 *       <pre>
 *       vhost orders:
 *         order-producer:  configure=^orders\.exchange$  write=^orders\.exchange$  read=^$
 *         order-consumer:  configure=^$                  write=^$                  read=^orders\.events\.q$
 *         intruder:        ^$  ^$  ^$        (валидный логин, ноль прав)
 *       vhost payments:
 *         payment-consumer: configure=^$                write=^$  read=^payments\.events\.q$
 *       </pre>
 *       Producer не может читать ЧЮ очередь, consumer не может писать,
 *       пользователь не может попасть в чужой vhost (connection refused),
 *       intruder не может ничего.</li>
 * </ul>
 *
 * <h3>Кластеризация (вариант nodeCount=3)</h3>
 * Узлы объединяются в кластер по docker-сети (dist-порты 4369/25672).
 * Quorum queue {@link #ORDERS_QUEUE} держит реплики на всех узлах
 * (Raft); падение одного узла не теряет и не блокирует сообщения
 * (majority 2/3), publisher confirms продолжают приходить.
 */
public final class SecureRabbitCluster implements AutoCloseable {

    public static final String IMAGE = "rabbitmq:3.13-management-alpine";

    // ---------- пользователи (per-service; значения — SecurityConstants) ----------
    /** Служебный admin для Management API (только лаборатория). */
    public static final String ADMIN_USER = SecurityConstants.RABBIT_ADMIN_USER;
    public static final String ADMIN_PASSWORD = SecurityConstants.RABBIT_ADMIN_PASSWORD;
    public static final String ORDER_PRODUCER = SecurityConstants.ORDER_PRODUCER;
    public static final String ORDER_PRODUCER_PASSWORD = SecurityConstants.ORDER_PRODUCER_PASSWORD;
    public static final String ORDER_CONSUMER = SecurityConstants.ORDER_CONSUMER;
    public static final String ORDER_CONSUMER_PASSWORD = SecurityConstants.ORDER_CONSUMER_PASSWORD;
    public static final String PAYMENT_CONSUMER = SecurityConstants.PAYMENT_CONSUMER;
    public static final String PAYMENT_CONSUMER_PASSWORD = SecurityConstants.PAYMENT_CONSUMER_PASSWORD;
    /** Валидный пользователь БЕЗ прав (демонстрация «доступа с запретом»). */
    public static final String INTRUDER = SecurityConstants.RABBIT_INTRUDER;
    public static final String INTRUDER_PASSWORD = SecurityConstants.RABBIT_INTRUDER_PASSWORD;

    // ---------- топология ----------
    public static final String VHOST_ORDERS = SecurityConstants.VHOST_ORDERS;
    public static final String VHOST_PAYMENTS = SecurityConstants.VHOST_PAYMENTS;
    public static final String ORDERS_EXCHANGE = SecurityConstants.ORDERS_EXCHANGE;
    public static final String ORDERS_QUEUE = SecurityConstants.ORDERS_QUEUE;
    public static final String ORDERS_ROUTING_KEY = SecurityConstants.ORDERS_ROUTING_KEY;
    public static final String PAYMENTS_EXCHANGE = SecurityConstants.PAYMENTS_EXCHANGE;
    public static final String PAYMENTS_QUEUE = SecurityConstants.PAYMENTS_QUEUE;
    public static final String PAYMENTS_ROUTING_KEY = SecurityConstants.PAYMENTS_ROUTING_KEY;

    /** rabbitmq.conf: AMQP только по TLS (5671), Management — 15672. */
    private static final String RABBITMQ_CONF = """
            management.listener.port = 15672
            listeners.ssl.default = 5671
            ssl_options.cacertfile = /etc/rabbitmq/tls/ca.crt
            ssl_options.certfile = /etc/rabbitmq/tls/server.crt
            ssl_options.keyfile = /etc/rabbitmq/tls/server.key
            ssl_options.verify = verify_peer
            ssl_options.fail_if_no_peer_cert = false
            ssl_options.cipher_suites = TLS_AES_256_GCM_SHA384:TLS_AES_128_GCM_SHA256:TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384
            """;

    private final TlsKit tls;
    private final Network network;
    private final int nodeCount;
    private final boolean quorumQueue;
    private final Path confFile;
    private final List<RabbitNode> nodes = new ArrayList<>();
    private final HttpClient http = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(5))
            .build();

    /**
     * @param nodeCount 1 (безопасность) или 3 (quorum queue + отказоустойчивость)
     * @param quorumQueue создавать ли ORDERS_QUEUE как quorum queue
     */
    public SecureRabbitCluster(int nodeCount, boolean quorumQueue) {
        if (nodeCount != 1 && nodeCount != 3) {
            throw new IllegalArgumentException("nodeCount: 1 или 3, получено " + nodeCount);
        }
        this.nodeCount = nodeCount;
        this.quorumQueue = quorumQueue;
        List<String> sans = new ArrayList<>(List.of("localhost", "127.0.0.1"));
        for (int i = 1; i <= 3; i++) {
            sans.add("rmq-" + i);
        }
        this.tls = new TlsKit(sans);
        this.network = Network.newNetwork();
        try {
            this.confFile = Files.writeString(
                    Files.createTempFile("mqsec15-rmq", ".conf"), RABBITMQ_CONF);
        } catch (Exception e) {
            throw new IllegalStateException("cannot materialize rabbitmq.conf", e);
        }
        for (int i = 1; i <= nodeCount; i++) {
            nodes.add(new RabbitNode(i));
        }
    }

    public int nodeCount() {
        return nodeCount;
    }

    public boolean quorumQueue() {
        return quorumQueue;
    }

    public RabbitNode node(int zeroBasedIndex) {
        return nodes.get(zeroBasedIndex);
    }

    // ============================ запуск ============================

    /**
     * Поднимает узлы последовательно (каждый следующий подключается к
     * rmq-1), затем настраивает vhost'ы, пользователей, permissions и
     * топологию через Management API от имени bootstrap-admin.
     */
    public void start() throws Exception {
        for (RabbitNode n : nodes) {
            n.start();
            awaitManagementReady(n);
            if (n.index() > 1) {
                n.joinCluster("rabbit@rmq-1");
                awaitManagementReady(n);
            }
        }
        provisionSecurityAndTopology();
    }

    /**
     * AMQP-фабрика: TLS (truststore = наш CA), указанный пользователь и
     * vhost. Хост/порт — наружный mapped-порт любого узла (в кластере
     * узлы взаимно доступны, для хоста достаточно одного).
     */
    public ConnectionFactory connectionFactory(int anyNodeIndex, String user, String password, String vhost)
            throws Exception {
        RabbitNode n = nodes.get(anyNodeIndex);
        SSLContext ctx = tls.sslContext();
        ConnectionFactory cf = new ConnectionFactory();
        cf.useSslProtocol(ctx);
        cf.setHost("localhost");
        cf.setPort(n.mappedAmqps());
        cf.setUsername(user);
        cf.setPassword(password);
        cf.setVirtualHost(vhost);
        cf.setConnectionTimeout(15_000);
        cf.setRequestedHeartbeat(10);
        return cf;
    }

    /**
     * На каких узлах сидит реплика очереди (quorum queue: по одной на
     * каждом из N; classic queue: ровно на одном).
     */
    public List<String> nodesHostingQueue(String vhost, String queue) {
        List<String> result = new ArrayList<>();
        for (RabbitNode n : nodes) {
            try {
                ExecResult r = n.exec("rabbitmqctl", "list_queues", "name", "-p", vhost);
                if (r.getExitCode() == 0 && r.getStdout().contains(queue)) {
                    result.add(n.alias());
                }
            } catch (Exception ignored) {
                // узел недоступен — не в списке
            }
        }
        return result;
    }

    // ============================ provision (Management API) ============================

    private void provisionSecurityAndTopology() throws Exception {
        RabbitNode n1 = nodes.get(0);
        // guest по умолчанию удаляем: «анонимного» доступа нет
        delete("/api/users/guest");
        create("/api/vhosts/" + VHOST_ORDERS, "");
        create("/api/vhosts/" + VHOST_PAYMENTS, "");
        // per-service пользователи
        createUser(ORDER_PRODUCER, ORDER_PRODUCER_PASSWORD);
        createUser(ORDER_CONSUMER, ORDER_CONSUMER_PASSWORD);
        createUser(PAYMENT_CONSUMER, PAYMENT_CONSUMER_PASSWORD);
        createUser(INTRUDER, INTRUDER_PASSWORD);
        // минимальные permissions
        perms(VHOST_ORDERS, ORDER_PRODUCER,
                "^orders\\.exchange$", "^orders\\.exchange$", "^$");
        perms(VHOST_ORDERS, ORDER_CONSUMER,
                "^$", "^$", "^orders\\.events\\.q$");
        perms(VHOST_ORDERS, INTRUDER, "^$", "^$", "^$");
        perms(VHOST_PAYMENTS, PAYMENT_CONSUMER,
                "^$", "^$", "^payments\\.events\\.q$");
        // топология (bootstrap-admin имеет полные права на оба vhost'а)
        createExchange(VHOST_ORDERS, ORDERS_EXCHANGE, "topic");
        createExchange(VHOST_PAYMENTS, PAYMENTS_EXCHANGE, "topic");
        createQueue(VHOST_ORDERS, ORDERS_QUEUE, quorumQueue);
        createQueue(VHOST_PAYMENTS, PAYMENTS_QUEUE, false);
        bind(VHOST_ORDERS, ORDERS_EXCHANGE, ORDERS_QUEUE, ORDERS_ROUTING_KEY);
        bind(VHOST_PAYMENTS, PAYMENTS_EXCHANGE, PAYMENTS_QUEUE, PAYMENTS_ROUTING_KEY);
    }

    private void createUser(String user, String password) throws Exception {
        int status = put("/api/users/" + user,
                Map.of("password", password, "tags", List.of()));
        if (status < 200 || status >= 300) {
            throw new IllegalStateException("cannot create user " + user + ": HTTP " + status);
        }
    }

    private void perms(String vhost, String user, String configure, String write, String read)
            throws Exception {
        int status = put("/api/permissions/" + enc(vhost) + "/" + enc(user),
                Map.of("configure", configure, "write", write, "read", read));
        if (status < 200 || status >= 300) {
            throw new IllegalStateException("cannot set permissions for " + user + ": HTTP " + status);
        }
    }

    private void createExchange(String vhost, String name, String type) throws Exception {
        int status = put("/api/exchanges/" + enc(vhost) + "/" + enc(name),
                Map.of("type", type, "durable", true, "auto_delete", false, "internal", false));
        require2xx(status, "create exchange " + name);
    }

    private void createQueue(String vhost, String name, boolean quorum) throws Exception {
        Map<String, Object> body = new java.util.HashMap<>();
        if (quorum) {
            body.put("x-queue-type", "quorum");
            body.put("x-quorum-initial-group-size", nodeCount);
        }
        int status = put("/api/queues/" + enc(vhost) + "/" + enc(name), body);
        require2xx(status, "create queue " + name);
    }

    private void bind(String vhost, String exchange, String queue, String routingKey) throws Exception {
        int status = put("/api/bindings/" + enc(vhost) + "/e/" + enc(exchange)
                + "/q/" + enc(queue), Map.of("routing_key", routingKey));
        require2xx(status, "bind " + queue);
    }

    // ---------- Management API (HTTP, bootstrap-admin) ----------

    private String baseUrl(RabbitNode n) {
        return "http://localhost:" + n.mappedMgmt() + "/api";
    }

    private int create(String path, String json) throws Exception {
        return request("PUT", path, json == null || json.isEmpty() ? "{}" : json);
    }

    private int put(String path, Map<String, ?> body) throws Exception {
        String json = body.isEmpty() ? "{}" : new com.fasterxml.jackson.databind.ObjectMapper()
                .writeValueAsString(body);
        return request("PUT", path, json);
    }

    private int delete(String path) throws Exception {
        return request("DELETE", path, "");
    }

    private int request(String method, String path, String json) throws Exception {
        HttpRequest req = HttpRequest.newBuilder()
                .uri(URI.create(baseUrl(nodes.get(0)) + path))
                .header("Authorization", basicAuth(ADMIN_USER, ADMIN_PASSWORD))
                .header("Content-Type", "application/json")
                .method(method, HttpRequest.BodyPublishers.ofString(json, StandardCharsets.UTF_8))
                .timeout(Duration.ofSeconds(10))
                .build();
        HttpResponse<String> resp = http.send(req, HttpResponse.BodyHandlers.ofString());
        return resp.statusCode();
    }

    private static String basicAuth(String user, String password) {
        return "Basic " + Base64.getEncoder().encodeToString(
                (user + ":" + password).getBytes(StandardCharsets.UTF_8));
    }

    private static String enc(String s) {
        return URLEncoder.encode(s, StandardCharsets.UTF_8).replace("+", "%20");
    }

    private static void require2xx(int status, String what) {
        if (status < 200 || status >= 300) {
            throw new IllegalStateException(what + " failed: HTTP " + status);
        }
    }

    private void awaitManagementReady(RabbitNode n) {
        long deadline = System.currentTimeMillis() + 180_000;
        Exception last = null;
        while (System.currentTimeMillis() < deadline) {
            try {
                HttpRequest req = HttpRequest.newBuilder()
                        .uri(URI.create(baseUrl(n) + "/api/overview"))
                        .header("Authorization", basicAuth(ADMIN_USER, ADMIN_PASSWORD))
                        .timeout(Duration.ofSeconds(5))
                        .GET()
                        .build();
                HttpResponse<String> resp = http.send(req, HttpResponse.BodyHandlers.ofString());
                if (resp.statusCode() == 200) {
                    return;
                }
            } catch (Exception e) {
                last = e;
            }
            sleep(500);
        }
        throw new IllegalStateException("rabbit node " + n.index() + " did not become ready", last);
    }

    // ============================ узел ============================

    /**
     * Один узел RabbitMQ. hostname = rmq-N (определяет nodename
     * rabbit@rmq-N), alias в docker-сети = rmq-N. Перезапуск —
     * docker stop/start того же контейнера (данные в слое контейнера).
     */
    public final class RabbitNode {

        private final int index;
        private GenericContainer<?> container;
        private Integer mappedAmqps;
        private Integer mappedMgmt;

        RabbitNode(int index) {
            this.index = index;
        }

        public int index() {
            return index;
        }

        public String alias() {
            return "rmq-" + index;
        }

        public Integer mappedAmqps() {
            return mappedAmqps;
        }

        public Integer mappedMgmt() {
            return mappedMgmt;
        }

        void start() throws Exception {
            container = new GenericContainer<>(DockerImageName.parse(IMAGE));
            container.withNetwork(network)
                    .withNetworkAliases(alias())
                    .withExposedPorts(5671, 15672)
                    .withCreateContainerCmdModifier(cmd -> cmd
                            .withHostName(alias())
                            .withName("mqsec15-rmq-" + index))
                    .withEnv("RABBITMQ_DEFAULT_USER", ADMIN_USER)
                    .withEnv("RABBITMQ_DEFAULT_PASS", ADMIN_PASSWORD)
                    .withCopyFileToContainer(MountableFile.forHostPath(tls.caCrt()),
                            "/etc/rabbitmq/tls/ca.crt")
                    .withCopyFileToContainer(MountableFile.forHostPath(tls.serverCrt()),
                            "/etc/rabbitmq/tls/server.crt")
                    .withCopyFileToContainer(MountableFile.forHostPath(tls.serverKey()),
                            "/etc/rabbitmq/tls/server.key")
                    .withCopyFileToContainer(MountableFile.forHostPath(confFile),
                            "/etc/rabbitmq/rabbitmq.conf");
            container.withStartupTimeout(Duration.ofMinutes(2));
            container.start();
            mappedAmqps = container.getMappedPort(5671);
            mappedMgmt = container.getMappedPort(15672);
        }

        /** stop_app -> join_cluster rabbit@rmq-1 -> start_app. */
        void joinCluster(String leader) throws Exception {
            ExecResult stop = exec("rabbitmqctl", "stop_app");
            if (stop.getExitCode() != 0) {
                throw new IllegalStateException("stop_app failed on " + alias() + ": " + stop.getStderr());
            }
            ExecResult join = exec("rabbitmqctl", "join_cluster", "--ram", leader);
            if (join.getExitCode() != 0) {
                throw new IllegalStateException("join_cluster failed on " + alias() + ": " + join.getStderr());
            }
            ExecResult start = exec("rabbitmqctl", "start_app");
            if (start.getExitCode() != 0) {
                throw new IllegalStateException("start_app failed on " + alias() + ": " + start.getStderr());
            }
        }

        /** docker stop (мягко) — узел «падает», данные сохраняются. */
        public void stop() throws Exception {
            org.testcontainers.DockerClientFactory.instance().client()
                    .stopContainerCmd(container.getContainerId())
                    .exec();
        }

        /** docker start — узел возвращается с прежними данными. */
        public void startAfterStop() throws Exception {
            org.testcontainers.DockerClientFactory.instance().client()
                    .startContainerCmd(container.getContainerId())
                    .exec();
        }

        public ExecResult exec(String... command) {
            try {
                return container.execInContainer(command);
            } catch (Exception e) {
                throw new IllegalStateException("exec on " + alias() + " failed: " + e.getMessage(), e);
            }
        }

        boolean isRunning() {
            return container != null && container.isRunning();
        }
    }

    @Override
    public void close() {
        for (RabbitNode n : nodes) {
            try {
                if (n.container != null) {
                    n.container.stop();
                }
            } catch (Exception ignored) {
            }
        }
        try {
            network.close();
        } catch (Exception ignored) {
        }
        tls.close();
    }

    private static void sleep(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted", e);
        }
    }
}
