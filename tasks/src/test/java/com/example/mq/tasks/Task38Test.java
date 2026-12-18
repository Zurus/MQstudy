package com.example.mq.tasks;

import com.example.mq.connectlab.lab.ConnectConstants;
import com.example.mq.connectlab.lab.ConnectContext;
import com.example.mq.connectlab.lab.ConnectRestClient;
import com.example.mq.connectlab.lab.ConnectScenarios;
import com.fasterxml.jackson.databind.ObjectMapper;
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
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;

/**
 * Задача 38: Kafka Connect — file source / JDBC sink / effectively-once /
 * poison / DLQ / pause-resume / метрики (docs/learning-map.md, P11).
 *
 * <p>Стек (Testcontainers): Kafka (KRaft, 2 listener'а: INTERNAL для
 * worker'а, EXTERNAL для лабораторий) + Postgres 16 (sink) + Connect
 * worker (тот же image apache/kafka:3.7.0, CMD = kafka-connect.sh,
 * plugin.path=/opt/kafka/connect — штатные file + jdbc).
 *
 * <p>Сценарий (тот же порядок, что standalone-запуск против
 * compose-профиля connect; шаги — ConnectScenarios):
 * <ol>
 *   <li>[0] clean slate; [1] worker и plugins;</li>
 *   <li>[2] file source → тема: 10 записей, append +5 → +5 (offsets-файл);</li>
 *   <li>[3] JDBC sink тема → Postgres: 20 записей → 20 строк (upsert по key);</li>
 *   <li>[4] offsets reset + reprocess: 20 строк, а не 40 (effectively-once);</li>
 *   <li>[5] poison, errors.tolerance=none → task FAILED, очередь встаёт;</li>
 *   <li>[6] tolerance=all + connect.dlq → поток идёт, poison в DLQ;</li>
 *   <li>[7] pause → lag=10, resume → +10 строк без потерь/дублей;</li>
 *   <li>[8] метрики и lag (task-state, lag, ошибки).</li>
 * </ol>
 *
 * <p>Эталон: git show reference/v1.0:connect-lab/src/test/java/com/example/mq/connectlab/lab/ConnectLabIntegrationTest.java
 * и .../ConnectScenarios.java.
 */
@Disabled("Задача 38 Kafka Connect (source/sink/DLQ/pause-resume): включите после выполнения (снять @Disabled — см. docs/learning-prompts.md)")
@Tag("task38")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
@EnabledIf("com.example.mq.tasks.test.DockerCondition#isDockerAvailable")
class Task38Test {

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

        connectWorker = new GenericContainer<>(DockerImageName.parse(ConnectConstants.KAFKA_IMAGE))
                .withNetwork(network)
                .withExposedPorts(8083);

        kafka.start();
        postgres.start();

        // Лаборатории (с хоста): mapped-адреса; worker (в сети): alias
        String hostKafkaBootstrap = kafka.getBootstrapServers();
        String hostPgUrl = postgres.getJdbcUrl();
        String workerKafkaBootstrap = KAFKA_INTERNAL_ALIAS + ":9092";
        String workerPgUrl = "jdbc:postgresql://" + PG_INTERNAL_ALIAS + ":5432/" + ConnectConstants.PG_DB;

        hostDataDir = Files.createTempDirectory("task38-connect-data");
        connectWorker = connectWorker
                .withFileSystemBind(hostDataDir.toAbsolutePath().toString(),
                        ConnectConstants.CONNECT_DATA_DIR,
                        org.testcontainers.containers.BindMode.READ_WRITE)
                .withCommand(
                        "/opt/kafka/bin/kafka-connect.sh",
                        "--bootstrap-server", workerKafkaBootstrap,
                        "--property", "group.id=mq-connect",
                        "--property", "key.converter=" + ConnectConstants.KEY_CONVERTER,
                        "--property", "value.converter=" + ConnectConstants.VALUE_CONVERTER,
                        "--property", "value.converter.schemas.enable=true",
                        "--property", "offset.storage.topic=" + ConnectConstants.OFFSETS_TOPIC,
                        "--property", "offset.storage.partitions=1",
                        "--property", "offset.storage.replication.factor=1",
                        "--property", "offset.flush.interval.ms=1000",
                        "--property", "config.storage.topic=" + ConnectConstants.CONFIGS_TOPIC,
                        "--property", "config.storage.replication.factor=1",
                        "--property", "status.storage.topic=" + ConnectConstants.STATUS_TOPIC,
                        "--property", "status.storage.partitions=1",
                        "--property", "status.storage.replication.factor=1",
                        "--property", "plugin.path=" + ConnectConstants.PLUGIN_PATH,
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
