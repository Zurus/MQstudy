package com.example.mq.securitylab.lab.kafka;

import com.example.mq.common.KafkaConstants;
import com.example.mq.securitylab.lab.SecurityConstants;
import com.example.mq.securitylab.lab.certs.TlsKit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.acl.AccessControlEntry;
import org.apache.kafka.common.acl.AccessControlEntryFilter;
import org.apache.kafka.common.acl.AclBinding;
import org.apache.kafka.common.acl.AclBindingFilter;
import org.apache.kafka.common.acl.AclOperation;
import org.apache.kafka.common.acl.AclPermissionType;
import org.apache.kafka.common.resource.PatternType;
import org.apache.kafka.common.resource.ResourcePattern;
import org.apache.kafka.common.resource.ResourcePatternFilter;
import org.apache.kafka.common.resource.ResourceType;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.MountableFile;
import com.github.dockerjava.api.model.PortBinding;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

/**
 * Этап 15: защищённый 3-брокерный Kafka-кластер (KRaft, без ZooKeeper).
 *
 * <pre>
 *   broker 1 (kafka-1)        broker 2 (kafka-2)        broker 3 (kafka-3)
 *   ┌──────────────┐          ┌──────────────┐          ┌──────────────┐
 *   │ broker+KRaft │◄────────►│ broker+KRaft │◄────────►│ broker+KRaft │
 *   │ CONTROLLER   │  SSL     │ CONTROLLER   │  SSL     │ CONTROLLER   │
 *   │  (9093)      │          │  (9093)      │          │  (9093)      │
 *   │ INTERNAL     │ SASL_SSL │ INTERNAL     │ SASL_SSL │ INTERNAL     │
 *   │  (9094)      │ (между   │  (9094)      │ брокера- │  (9094)      │
 *   │ EXTERNAL     │ ми)      │ EXTERNAL     │ ми)      │ EXTERNAL     │
 *   │  (9092)      │          │  (9092)      │          │  (9092)      │
 *   └──────┬───────┘          └──────┬───────┘          └──────┬───────┘
 *          │ SASL_SSL (localhost:19091..19093, фикс. порты хоста)
 *          ▼
 *      клиенты: SASL/PLAIN-принципал + TLS (truststore = CA)
 * </pre>
 *
 * <p><b>Модель безопасности</b> (собирает три независимых механизма):
 * <ul>
 *   <li><b>Аутентификация</b> — SASL/PLAIN на обоих listener'ах клиентов
 *       и между брокерами: каждый клиент — свой принципал
 *       (User:orders-producer, User:orders-consumer, User:intruder…);</li>
 *   <li><b>Авторизация</b> — StandardAuthorizer + ACL: принципалу можно
 *       только перечисленные операции на перечисленных ресурсах
 *       (топик/группа); всё остальное — TopicAuthorizationException /
 *       GroupAuthorizationException. Super-пользователи — только admin
 *       (операционный) и kafka-internal (межброкерный принципал);</li>
 *   <li><b>Шифрование</b> — TLS (SASL_SSL) на всех listener'ах: трафик
 *       клиентов, межброкерный трафик и KRaft-кворум шифруются
 *       сертификатом из {@link TlsKit}.</li>
 * </ul>
 *
 * <p><b>Отказоустойчивость</b>: каждый топик — RF=3
 * (реплика на всех трёх брокерах), {@code min.insync.replicas=2},
 * producer — {@code acks=all}. Убит один брокер — записи уже закоммичены
 * (подтверждены ≥2 репликами) и доступны с оставшихся; убиты два —
 * writer'ы получают NotEnoughReplicas (лучше отказ записи, чем потеря).
 *
 * <p>Перезапуск «убитого» брокера — {@code docker start} того же
 * контейнера (данные в слое контейнера сохраняются): брокер возвращается
 * в кластер с прежним node.id и догоняет логи.
 */
public final class SecureKafkaCluster implements AutoCloseable {

    public static final String IMAGE = "apache/kafka:3.7.0";
    public static final int BROKER_COUNT = 3;

    /** Фиксированные порты хоста EXTERNAL-listener'а: 19091/19092/19093. */
    public static final int EXTERNAL_PORT_BASE = SecurityConstants.KAFKA_EXTERNAL_PORT_BASE;

    // ---------- принципалы (по одному на роль; значения — SecurityConstants) ----------
    public static final String ADMIN_USER = SecurityConstants.ADMIN_USER;
    public static final String ADMIN_PASSWORD = SecurityConstants.ADMIN_PASSWORD;
    /** Межброкерный принципал (SASL на INTERNAL-listener'е). */
    public static final String INTERNAL_USER = SecurityConstants.INTERNAL_USER;
    public static final String INTERNAL_PASSWORD = SecurityConstants.INTERNAL_PASSWORD;
    public static final String ORDERS_PRODUCER = SecurityConstants.ORDERS_PRODUCER;
    public static final String ORDERS_PRODUCER_PASSWORD = SecurityConstants.ORDERS_PRODUCER_PASSWORD;
    public static final String ORDERS_CONSUMER = SecurityConstants.ORDERS_CONSUMER;
    public static final String ORDERS_CONSUMER_PASSWORD = SecurityConstants.ORDERS_CONSUMER_PASSWORD;
    public static final String PAYMENTS_CONSUMER = SecurityConstants.PAYMENTS_CONSUMER;
    public static final String PAYMENTS_CONSUMER_PASSWORD = SecurityConstants.PAYMENTS_CONSUMER_PASSWORD;
    public static final String INTRUDER = SecurityConstants.INTRUDER;
    public static final String INTRUDER_PASSWORD = SecurityConstants.INTRUDER_PASSWORD;

    /** Топик для отказоустойчивых тестов (RF=3, min.insync.replicas=2). */
    public static final String SURVIVAL_TOPIC = SecurityConstants.SURVIVAL_TOPIC;
    public static final String SURVIVAL_GROUP = SecurityConstants.SURVIVAL_GROUP;

    private final TlsKit tls;
    private final Network network;
    private final String clusterId;
    private final List<GenericContainer<?>> brokers = new ArrayList<>();

    public SecureKafkaCluster() {
        this.tls = new TlsKit(List.of("localhost", "127.0.0.1", "kafka-1", "kafka-2", "kafka-3"));
        this.network = Network.newNetwork();
        this.clusterId = Uuid.randomUuid().toString();
        for (int i = 1; i <= BROKER_COUNT; i++) {
            brokers.add(buildBroker(i));
        }
    }

    // ============================ запуск ============================

    /**
     * Поднимает всех трёх брокеров (KRaft-кворум формируется сам) и ждёт,
     * пока кластер ответит на admin-запрос; затем создаёт топики и ACL.
     */
    public void start() throws Exception {
        List<Thread> starters = new ArrayList<>();
        for (GenericContainer<?> b : brokers) {
            Thread t = new Thread(b::start);
            t.start();
            starters.add(t);
        }
        for (Thread t : starters) {
            t.join(TimeUnit.MINUTES.toMillis(4));
        }
        awaitAdminReady(Duration.ofMinutes(4));
        provisionTopicsAndAcls();
    }

    private GenericContainer<?> buildBroker(int i) {
        GenericContainer<?> c = new GenericContainer<>(DockerImageName.parse(IMAGE));
        c.withNetwork(network)
                .withNetworkAliases("kafka-" + i)
                .withCreateContainerCmdModifier(cmd -> cmd
                        .withHostName("kafka-" + i)
                        .withName("mqsec15-kafka-" + i)
                        .withPortBindings(PortBinding.parse((EXTERNAL_PORT_BASE + i) + ":9092")))
                .withCopyFileToContainer(MountableFile.forHostPath(tls.serverP12()),
                        "/etc/kafka/tls/server.p12")
                .withCopyFileToContainer(MountableFile.forHostPath(tls.truststoreP12()),
                        "/etc/kafka/tls/truststore.p12");

        Map<String, String> env = new HashMap<>();
        // KRaft: один контейнер — и broker, и controller; кворум из 3 voters
        env.put("KAFKA_NODE_ID", String.valueOf(i));
        env.put("KAFKA_PROCESS_ROLES", "broker,controller");
        env.put("KAFKA_CONTROLLER_QUORUM_VOTERS", "1@kafka-1:9093,2@kafka-2:9093,3@kafka-3:9093");
        env.put("KAFKA_CLUSTER_ID", clusterId);
        // Три listener'а: KRaft-кворум (SSL), межброкерный (SASL_SSL),
        // внешний для клиентов (SASL_SSL). Каждый — свой протокол.
        env.put("KAFKA_LISTENERS",
                "CONTROLLER://0.0.0.0:9093,INTERNAL://0.0.0.0:9094,EXTERNAL://0.0.0.0:9092");
        env.put("KAFKA_ADVERTISED_LISTENERS",
                "CONTROLLER://kafka-%d:9093,INTERNAL://kafka-%d:9094,EXTERNAL://localhost:%d"
                        .formatted(i, i, EXTERNAL_PORT_BASE + i));
        env.put("KAFKA_LISTENER_SECURITY_PROTOCOL_MAP",
                "CONTROLLER:SSL,INTERNAL:SASL_SSL,EXTERNAL:SASL_SSL");
        env.put("KAFKA_INTER_BROKER_LISTENER_NAME", "INTERNAL");
        env.put("KAFKA_CONTROLLER_LISTENER_NAMES", "CONTROLLER");
        // Внутренние топики — реплицируем на всех трёх
        env.put("KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR", "3");
        env.put("KAFKA_OFFSETS_TOPIC_MIN_ISR", "2");
        env.put("KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR", "3");
        env.put("KAFKA_TRANSACTION_STATE_LOG_MIN_ISR", "2");
        env.put("KAFKA_NUM_PARTITIONS", "3");
        env.put("KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS", "0");
        env.put("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "false");
        // SASL/PLAIN: межброкерный и клиентские принципалы
        env.put("KAFKA_SASL_ENABLED_MECHANISMS", "PLAIN");
        env.put("KAFKA_SASL_MECHANISM_INTER_BROKER_PROTOCOL", "PLAIN");
        env.put("KAFKA_LISTENER_NAME_INTERNAL_SASL_JAAS_CONFIG",
                jaas(INTERNAL_USER, INTERNAL_PASSWORD, ADMIN_USER, ADMIN_PASSWORD));
        env.put("KAFKA_LISTENER_NAME_EXTERNAL_SASL_JAAS_CONFIG", jaas(
                ADMIN_USER, ADMIN_PASSWORD,
                ORDERS_PRODUCER, ORDERS_PRODUCER_PASSWORD,
                ORDERS_CONSUMER, ORDERS_CONSUMER_PASSWORD,
                PAYMENTS_CONSUMER, PAYMENTS_CONSUMER_PASSWORD,
                INTRUDER, INTRUDER_PASSWORD));
        // TLS: keystore (серверный сертификат) + truststore (наш CA)
        env.put("KAFKA_SSL_KEYSTORE_LOCATION", "/etc/kafka/tls/server.p12");
        env.put("KAFKA_SSL_KEYSTORE_PASSWORD", TlsKit.STORE_PASSWORD);
        env.put("KAFKA_SSL_KEY_PASSWORD", TlsKit.STORE_PASSWORD);
        env.put("KAFKA_SSL_KEYSTORE_TYPE", "PKCS12");
        env.put("KAFKA_SSL_TRUSTSTORE_LOCATION", "/etc/kafka/tls/truststore.p12");
        env.put("KAFKA_SSL_TRUSTSTORE_PASSWORD", TlsKit.STORE_PASSWORD);
        env.put("KAFKA_SSL_TRUSTSTORE_TYPE", "PKCS12");
        // брокеры проверяют SAN хостов, к которым ходят (кворум, репликация)
        env.put("KAFKA_SSL_ENDPOINT_IDENTIFICATION_ALGORITHM", "https");
        // Авторизация: StandardAuthorizer; super — только admin и межброкерный
        env.put("KAFKA_AUTHORIZER_CLASS_NAME", "org.apache.kafka.metadata.authorizer.StandardAuthorizer");
        env.put("KAFKA_SUPER_USERS", "User:" + ADMIN_USER + ",User:" + INTERNAL_USER);
        env.put("KAFKA_LOG_DIRS", "/tmp/kafka-combined-logs");
        c.withEnv(env);
        c.withStartupTimeout(Duration.ofMinutes(3));
        return c;
    }

    /** JAAS-строка PLAIN-механизма: список user_x="...". */
    private static String jaas(String... userPassPairs) {
        StringBuilder sb = new StringBuilder(
                "org.apache.kafka.common.security.plain.PlainLoginModule required ");
        for (int i = 0; i < userPassPairs.length; i += 2) {
            if (i > 0) {
                sb.append(' ');
            }
            sb.append("user_").append(userPassPairs[i]).append("=\"").append(userPassPairs[i + 1]).append('"');
        }
        sb.append(';');
        return sb.toString();
    }

    private void awaitAdminReady(Duration timeout) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeout.toMillis();
        Exception last = null;
        while (System.currentTimeMillis() < deadline) {
            try (Admin admin = Admin.create(adminClientConfigs())) {
                admin.describeCluster().clusterId().get(10, TimeUnit.SECONDS);
                return;
            } catch (Exception e) {
                last = e;
                Thread.sleep(2000);
            }
        }
        throw new IllegalStateException("Kafka cluster not ready after " + timeout, last);
    }

    /**
     * Базовая топология: два доменных топика RF=3 + min.insync.replicas=2
     * и минимальный набор ACL (см. javadoc класса).
     */
    private void provisionTopicsAndAcls() throws Exception {
        try (Admin admin = Admin.create(adminClientConfigs())) {
            createTopic(admin, KafkaConstants.ORDERS_EVENTS_TOPIC, 3, 3);
            createTopic(admin, KafkaConstants.PAYMENTS_EVENTS_TOPIC, 3, 3);
            admin.createAcls(baseAcls()).all().get(30, TimeUnit.SECONDS);
        }
    }

    /**
     * Минимальный набор ACL. AclBinding несёт ровно ОДНУ операцию,
     * поэтому каждая (ресурс, принципал, операция) — отдельная строка.
     */
    static List<AclBinding> baseAcls() {
        List<AclBinding> acls = new ArrayList<>();
        // orders.events: producer пишет, orders- и payments-consumer читают
        acls.addAll(topicAcls(KafkaConstants.ORDERS_EVENTS_TOPIC, ORDERS_PRODUCER, AclOperation.WRITE, AclOperation.DESCRIBE));
        acls.addAll(topicAcls(KafkaConstants.ORDERS_EVENTS_TOPIC, ORDERS_CONSUMER, AclOperation.READ, AclOperation.DESCRIBE));
        acls.addAll(topicAcls(KafkaConstants.ORDERS_EVENTS_TOPIC, PAYMENTS_CONSUMER, AclOperation.READ, AclOperation.DESCRIBE));
        // consumer group: Read=fetch, Write=commit offsets
        acls.addAll(groupAcls("orders-consumer-group", ORDERS_CONSUMER, AclOperation.READ, AclOperation.WRITE));
        // payments.events: читает только payments-consumer
        acls.addAll(topicAcls(KafkaConstants.PAYMENTS_EVENTS_TOPIC, PAYMENTS_CONSUMER, AclOperation.READ, AclOperation.DESCRIBE));
        acls.addAll(groupAcls("payments-consumer-group", PAYMENTS_CONSUMER, AclOperation.READ, AclOperation.WRITE));
        // offsets-топик: consumer'ам нужно читать/писать offsets
        acls.addAll(topicAcls("__consumer_offsets", ORDERS_CONSUMER, AclOperation.READ, AclOperation.WRITE));
        acls.addAll(topicAcls("__consumer_offsets", PAYMENTS_CONSUMER, AclOperation.READ, AclOperation.WRITE));
        return acls;
    }

    public static List<AclBinding> topicAcls(String topic, String principal, AclOperation... ops) {
        return acls(new ResourcePattern(ResourceType.TOPIC, topic, PatternType.LITERAL), principal, ops);
    }

    public static List<AclBinding> groupAcls(String group, String principal, AclOperation... ops) {
        return acls(new ResourcePattern(ResourceType.GROUP, group, PatternType.LITERAL), principal, ops);
    }

    private static List<AclBinding> acls(ResourcePattern resource, String principal, AclOperation... ops) {
        List<AclBinding> result = new ArrayList<>();
        for (AclOperation op : ops) {
            result.add(new AclBinding(resource,
                    new AccessControlEntry("User:" + principal, "*", op, AclPermissionType.ALLOW)));
        }
        return result;
    }

    public static void createTopic(Admin admin, String name, int partitions, int replicationFactor) throws Exception {
        NewTopic t = new NewTopic(name, partitions, (short) replicationFactor)
                .configs(Map.of("min.insync.replicas", "2"));
        try {
            admin.createTopics(List.of(t)).all().get(30, TimeUnit.SECONDS);
        } catch (ExecutionException e) {
            if (!(e.getCause() instanceof org.apache.kafka.common.errors.TopicExistsException)) {
                throw e;
            }
        }
    }

    /**
     * Топик для отказоустойчивых тестов (RF=3, min.insync.replicas=2)
     * + минимальные ACL для orders-producer/consumer и своей группы.
     */
    public void provisionSurvivalTopic() throws Exception {
        try (Admin admin = Admin.create(adminClientConfigs())) {
            createTopic(admin, SURVIVAL_TOPIC, 3, 3);
            List<AclBinding> acls = new ArrayList<>();
            acls.addAll(topicAcls(SURVIVAL_TOPIC, ORDERS_PRODUCER,
                    AclOperation.WRITE, AclOperation.DESCRIBE));
            acls.addAll(topicAcls(SURVIVAL_TOPIC, ORDERS_CONSUMER,
                    AclOperation.READ, AclOperation.DESCRIBE));
            acls.addAll(groupAcls(SURVIVAL_GROUP, ORDERS_CONSUMER,
                    AclOperation.READ, AclOperation.WRITE));
            admin.createAcls(acls).all().get(30, TimeUnit.SECONDS);
        }
    }

    // ============================ клиенты ============================

    /** Bootstrap EXTERNAL-listener'а (фиксированные порты хоста). */
    public String bootstrapExternal() {
        StringBuilder sb = new StringBuilder();
        for (int i = 1; i <= BROKER_COUNT; i++) {
            if (i > 1) {
                sb.append(',');
            }
            sb.append("localhost:").append(EXTERNAL_PORT_BASE + i);
        }
        return sb.toString();
    }

    /** TLS-часть конфига клиента (truststore = наш CA). */
    private Properties baseClientProps() {
        Properties p = new Properties();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapExternal());
        p.put("security.protocol", "SASL_SSL");
        p.put("sasl.mechanism", "PLAIN");
        p.put("ssl.truststore.location", tls.truststoreP12().toString());
        p.put("ssl.truststore.password", TlsKit.STORE_PASSWORD);
        p.put("ssl.truststore.type", "PKCS12");
        // hostname-проверка: advertised-хост localhost есть в SAN
        p.put("ssl.endpoint.identification.algorithm", "https");
        return p;
    }

    private Properties withSasl(Properties p, String user, String password) {
        p.put("sasl.jaas.config",
                "org.apache.kafka.common.security.plain.PlainLoginModule required "
                        + "username=\"" + user + "\" password=\"" + password + "\";");
        return p;
    }

    /** Конфиг admin-клиента от имени super-пользователя. */
    public Properties adminClientConfigs() {
        return withSasl(baseClientProps(), ADMIN_USER, ADMIN_PASSWORD);
    }

    /** Конфиг admin-клиента от имени ЛЮБОГО принципала (для проверок ACL). */
    public Properties adminClientConfigs(String user, String password) {
        return withSasl(baseClientProps(), user, password);
    }

    /** Конфиг producer'а: acks=all + SASL от имени указанного принципала. */
    public Properties producerConfigs(String user, String password) {
        Properties p = withSasl(baseClientProps(), user, password);
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        p.put(ProducerConfig.ACKS_CONFIG, "all");
        return p;
    }

    /** Конфиг consumer'а: ручные коммиты, earliest, SASL от имени принципала. */
    public Properties consumerConfigs(String user, String password, String group) {
        Properties p = withSasl(baseClientProps(), user, password);
        p.put(ConsumerConfig.GROUP_ID_CONFIG, group);
        p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        p.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        p.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "100");
        return p;
    }

    // ============================ управление узлами ============================

    /** «Убивает» брокер (docker stop). Индекс: 0..2. */
    public void stopBroker(int index) throws Exception {
        GenericContainer<?> b = brokers.get(index);
        DockerClientFactory.instance().client()
                .stopContainerCmd(b.getContainerId())
                .exec();
    }

    /** Возвращает брокер (docker start того же контейнера — данные на месте). */
    public void startBroker(int index) throws Exception {
        GenericContainer<?> b = brokers.get(index);
        DockerClientFactory.instance().client()
                .startContainerCmd(b.getContainerId())
                .exec();
    }

    /**
     * Ждём, пока ISR по всем партициям топика станет равным expected
     * (все брокеры вернулись в синхронный реплицирование).
     */
    public void waitForIsr(String topic, int expected, Duration timeout) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeout.toMillis();
        Exception last = null;
        while (System.currentTimeMillis() < deadline) {
            try (Admin admin = Admin.create(adminClientConfigs())) {
                Map<String, TopicDescription> d =
                        admin.describeTopics(List.of(topic)).all().get(10, TimeUnit.SECONDS);
                boolean all = true;
                for (TopicPartitionInfo pi : d.get(topic).partitions()) {
                    if (pi.isr().size() < expected) {
                        all = false;
                        break;
                    }
                }
                if (all) {
                    return;
                }
            } catch (Exception e) {
                last = e;
            }
            Thread.sleep(2000);
        }
        throw new IllegalStateException(
                "ISR of " + topic + " did not reach " + expected + " within " + timeout, last);
    }

    /** Список ACL для удобной проверки (admin-клиент). */
    public Map<String, List<AccessControlEntry>> describeAcls() throws Exception {
        try (Admin admin = Admin.create(adminClientConfigs())) {
            var result = admin.describeAcls(AclBindingFilter.ANY).values().get(10, TimeUnit.SECONDS);
            Map<String, List<AccessControlEntry>> byPrincipal = new HashMap<>();
            for (AclBinding b : result) {
                byPrincipal.computeIfAbsent(b.entry().principal(), k -> new ArrayList<>())
                        .add(b.entry());
            }
            return byPrincipal;
        }
    }

    @Override
    public void close() {
        for (GenericContainer<?> b : brokers) {
            try {
                b.stop();
            } catch (Exception ignored) {
            }
        }
        try {
            network.close();
        } catch (Exception ignored) {
        }
        tls.close();
    }
}
