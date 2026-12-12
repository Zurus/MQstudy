package com.example.mq.connectlab.lab;

import com.example.mq.connectlab.test.DockerCondition;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.TestMethodOrder;
import org.junit.jupiter.api.condition.EnabledIf;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;

/**
 * Этап 17: сквозная интеграционная проверка Kafka Connect (Testcontainers).
 *
 * <p>Стек:
 * <ul>
 *   <li>Kafka (KRaft, image apache/kafka:3.7.0) — два listener'а:
 *       INTERNAL (alias kafka-internal:9092 — для worker'а) и
 *       EXTERNAL (host:19092 → mapped port — для лабораторий);</li>
 *   <li>Postgres 16 (alias pg-internal:5432) — sink для JDBC sink-коннектора;</li>
 *   <li>Connect worker — ТОТ ЖЕ image apache/kafka:3.7.0, но вместо брокера
 *       запущен командой kafka-connect.sh (vanilla-дистрибутив содержит
 *       штатные коннекторы file + jdbc, plugin.path=/opt/kafka/connect).
 *       Официальный сценарий использования этого образа:
 *       {@code docker run ... apache/kafka /opt/kafka/bin/kafka-connect.sh ... docker-run}.</li>
 * </ul>
 *
 * <p>Без Docker тесты пропускаются (DockerCondition); unit-тесты (REST-клиент)
 * при этом работают.
 *
 * <p>Сценарий — тот же, что standalone-запуск против compose:
 * file→topic, topic→Postgres, effectively-once через reset offsets,
 * poison record (task FAILED), DLQ, pause/resume, метрики/lag.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
@EnabledIf("com.example.mq.connectlab.test.DockerCondition#isDockerAvailable")
class ConnectLabIntegrationTest {

    private static final String KAFKA_INTERNAL_ALIAS = "kafka-internal";
    private static final String PG_INTERNAL_ALIAS = "pg-internal";

    private KafkaContainer kafka;
    private PostgreSQLContainer<?> postgres;
    private GenericContainer<?> connectWorker;

    private ConnectContext ctx;
    private ConnectRestClient rest;
    private Path hostDataDir;

    @BeforeAll
    void setUp() throws Exception {
        // Общая сеть: worker'у нужны ВНУТРЕННИЕ адреса (alias), лабораториям —
        // host-mapped. Для Kafka это два listener'а, для Postgres — alias + mapped port.
        Network network = Network.newNetwork();

        kafka = new KafkaContainer(DockerImageName.parse(ConnectConstants.KAFKA_IMAGE))
                .withNetwork(network)
                .withNetworkAliases(KAFKA_INTERNAL_ALIAS)
                .withExposedPorts(19092)
                .withEnv("KAFKA_NODE_ID", "1")
                .withEnv("KAFKA_PROCESS_ROLES", "broker,controller")
                .withEnv("KAFKA_LISTENERS",
                        "EXTERNAL://:19092,INTERNAL://:9092,CONTROLLER://:9093")
                .withEnv("KAFKA_ADVERTISED_LISTENERS",
                        "EXTERNAL://localhost:19092,INTERNAL://" + KAFKA_INTERNAL_ALIAS + ":9092")
                .withEnv("KAFKA_LISTENER_SECURITY_PROTOCOL_MAP",
                        "EXTERNAL:PLAINTEXT,INTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT")
                .withEnv("KAFKA_INTER_BROKER_LISTENER_NAME", "INTERNAL")
                .withEnv("KAFKA_CONTROLLER_LISTENER_NAMES", "CONTROLLER")
                .withEnv("KAFKA_CONTROLLER_QUORUM_VOTERS", "1@localhost:9093")
                .withEnv("KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR", "1")
                .withEnv("KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR", "1")
                .withEnv("KAFKA_TRANSACTION_STATE_LOG_MIN_ISR", "1")
                .withEnv("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "true");

        postgres = new PostgreSQLContainer<>(DockerImageName.parse(ConnectConstants.POSTGRES_IMAGE))
                .withNetwork(network)
                .withNetworkAliases(PG_INTERNAL_ALIAS)
                .withDatabaseName(ConnectConstants.PG_DB)
                .withUsername(ConnectConstants.PG_USER)
                .withPassword(ConnectConstants.PG_PASSWORD);

        // Worker: тот же image, что Kafka, но CMD заменён на kafka-connect.sh
        // (distributed mode; KRaft-контекст «docker-run»; ZK не нужен).
        connectWorker = new GenericContainer<>(DockerImageName.parse(ConnectConstants.KAFKA_IMAGE))
                .withNetwork(network)
                .withExposedPorts(8083);

        kafka.start();
        postgres.start();

        // Лаборатории (с хоста): mapped-адреса
        String hostKafkaBootstrap = kafka.getBootstrapServers();
        String hostPgUrl = postgres.getJdbcUrl();
        // Worker (внутри сети): alias
        String workerKafkaBootstrap = KAFKA_INTERNAL_ALIAS + ":9092";
        String workerPgUrl = "jdbc:postgresql://" + PG_INTERNAL_ALIAS + ":5432/" + ConnectConstants.PG_DB;

        // Каталог file-source: bind-mount хостового каталога в контейнер —
        // lab пишет/дописывает строки на хосте, file-source читает их в контейнере.
        hostDataDir = Files.createTempDirectory("connect-lab");
        connectWorker = connectWorker
                .withFileSystemBind(hostDataDir.toAbsolutePath().toString(),
                        ConnectConstants.CONNECT_DATA_DIR,
                        org.testcontainers.containers.BindMode.READ_WRITE)
                .withCommand(
                        "/opt/kafka/bin/kafka-connect.sh",
                        "--bootstrap-server", workerKafkaBootstrap,
                        "--property", "group.id=mq-connect",
                        "--property", "key.converter=org.apache.kafka.connect.storage.StringConverter",
                        "--property", "value.converter=org.apache.kafka.connect.json.JsonConverter",
                        "--property", "value.converter.schemas.enable=true",
                        "--property", "offset.storage.topic=connect-offsets",
                        "--property", "offset.storage.partitions=1",
                        "--property", "offset.storage.replication.factor=1",
                        "--property", "offset.flush.interval.ms=1000",
                        "--property", "config.storage.topic=connect-configs",
                        "--property", "config.storage.replication.factor=1",
                        "--property", "status.storage.topic=connect-status",
                        "--property", "status.storage.partitions=1",
                        "--property", "status.storage.replication.factor=1",
                        "--property", "plugin.path=/opt/kafka/connect",
                        "--property", "topic.creation.enable=true",
                        "docker-run");
        connectWorker.start();

        ctx = new ConnectContext(
                hostKafkaBootstrap,
                "http://127.0.0.1:" + connectWorker.getMappedPort(8083),
                hostPgUrl,
                workerPgUrl,
                ConnectConstants.PG_USER,
                ConnectConstants.PG_PASSWORD,
                hostDataDir,
                new ObjectMapper());

        rest = new ConnectRestClient(ctx.connectBaseUrl(), ctx.json());
        rest.waitForWorkerUp(Duration.ofMinutes(2));
    }

    @AfterAll
    void tearDown() {
        if (rest != null) {
            rest.close();
        }
        if (connectWorker != null) {
            connectWorker.stop();
        }
        if (postgres != null) {
            postgres.stop();
        }
        if (kafka != null) {
            kafka.stop();
        }
        deleteRecursive(hostDataDir);
    }

    // ---- шаги (тот же порядок, что standalone) ----

    @Test
    @Order(0)
    void cleanSlate() throws Exception {
        try (ConnectScenarios s = new ConnectScenarios(ctx, rest)) {
            s.step00CleanSlate();
        }
    }

    @Test
    @Order(1)
    void workerAndPlugins() {
        try (ConnectScenarios s = new ConnectScenarios(ctx, rest)) {
            s.step01WorkerAndPlugins();
        }
    }

    @Test
    @Order(2)
    void fileSourceToTopic() throws Exception {
        try (ConnectScenarios s = new ConnectScenarios(ctx, rest)) {
            s.step02FileSourceToTopic();
        }
    }

    @Test
    @Order(3)
    void jdbcSinkToPostgres() throws Exception {
        try (ConnectScenarios s = new ConnectScenarios(ctx, rest)) {
            s.step03JdbcSinkToPostgres();
        }
    }

    @Test
    @Order(4)
    void effectivelyOnceAfterOffsetReset() throws Exception {
        try (ConnectScenarios s = new ConnectScenarios(ctx, rest)) {
            s.step04ResetOffsetsUpsert();
        }
    }

    @Test
    @Order(5)
    void poisonFreezesTask() throws Exception {
        try (ConnectScenarios s = new ConnectScenarios(ctx, rest)) {
            s.step05PoisonFreezesTask();
        }
    }

    @Test
    @Order(6)
    void dlqRescuesStream() throws Exception {
        try (ConnectScenarios s = new ConnectScenarios(ctx, rest)) {
            s.step06DlqRescuesStream();
        }
    }

    @Test
    @Order(7)
    void pauseResumeNoLoss() throws Exception {
        try (ConnectScenarios s = new ConnectScenarios(ctx, rest)) {
            s.step07PauseResumeNoLoss();
        }
    }

    @Test
    @Order(8)
    void metricsOffsetsAndLag() {
        try (ConnectScenarios s = new ConnectScenarios(ctx, rest)) {
            s.step08MetricsAndLag();
        }
    }

    // ==================== helpers ====================

    private static void deleteRecursive(Path dir) {
        if (dir == null) {
            return;
        }
        try (var files = Files.walk(dir)) {
            files.sorted(java.util.Comparator.reverseOrder()).forEach(p -> {
                try {
                    Files.deleteIfExists(p);
                } catch (Exception ignore) {
                    // best effort
                }
            });
        } catch (Exception ignore) {
            // best effort
        }
    }
}
