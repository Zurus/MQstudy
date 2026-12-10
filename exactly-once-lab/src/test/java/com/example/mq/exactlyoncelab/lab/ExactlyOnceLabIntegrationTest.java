package com.example.mq.exactlyoncelab.lab;

import com.example.mq.exactlyoncelab.lab.PlainConsumerScenarios.Mode;
import com.example.mq.exactlyoncelab.lab.PlainConsumerScenarios.Outcome;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIf;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Этап 13: лаборатория delivery semantics — каждый сценарий прогоняется
 * против реального Kafka (Testcontainers) с «крашем» посреди обработки
 * и рестартом consumer'а.
 *
 * <p>Требования этапа 13:
 * <ol>
 *   <li>at-most-once: сбой между commit'ом и обработкой — запись ПОТЕРЯНА;</li>
 *   <li>at-least-once: сбой между обработкой и commit'ом — запись доставлена
 *       повторно, наивная обработка даёт ДВА бизнес-эффекта;</li>
 *   <li>effectively-once: та же повторная доставка, но идемпотентная
 *       обработка (маркер eventId) — бизнес-эффект ровно ОДИН;</li>
 *   <li>EOS (Kafka Streams v2): «краш» внутри транзакции — abort,
 *       восстановление с последнего commit'а; в output ровно total
 *       уникальных записей (потерь нет, дублей нет).</li>
 * </ol>
 *
 * <p>Без Docker-демона тесты класса пропускаются автоматически.
 */
@EnabledIf("com.example.mq.exactlyoncelab.test.DockerCondition#isDockerAvailable")
class ExactlyOnceLabIntegrationTest {

    static final KafkaContainer KAFKA =
            new KafkaContainer(DockerImageName.parse("apache/kafka:3.7.0"));

    static String bootstrap;

    @BeforeAll
    static void startKafka() {
        if (DockerClientFactory.instance().isDockerAvailable()) {
            KAFKA.start();
            bootstrap = KAFKA.getBootstrapServers();
        }
    }

    @AfterAll
    static void stopKafka() {
        if (KAFKA.isRunning()) {
            KAFKA.stop();
        }
    }

    static final int TOTAL = 60;
    static final int CRASH_AT = 40;

    /** 1) at-most-once: commit -> process. Краш после commit — запись потеряна. */
    @Test
    void atMostOnce_crashBetweenCommitAndProcess_losesRecord() throws Exception {
        String topic = "lab-am-" + runId();
        createTopic(topic);

        Outcome o = new PlainConsumerScenarios().run(
                bootstrap, topic, Mode.AT_MOST_ONCE, TOTAL, CRASH_AT);

        assertThat(o.lost())
                .as("запись между commit и process ПОТЕРЯНА (at-most-once): %s", o)
                .isEqualTo(1);
        assertThat(o.duplicates()).as("повторов доставки нет: %s", o).isZero();
        assertThat(o.effects()).as("эффектов на одну запись меньше: %s", o)
                .isEqualTo(TOTAL - 1);
    }

    /**
     * 2) at-least-once: process -> commit. Краш после эффекта — запись
     *    доставлена повторно; наивная (неидемпотентная) обработка
     *    исполнила эффект ДВАЖДЫ.
     */
    @Test
    void atLeastOnce_crashBetweenProcessAndCommit_deliversDuplicateEffect() throws Exception {
        String topic = "lab-al-" + runId();
        createTopic(topic);

        Outcome o = new PlainConsumerScenarios().run(
                bootstrap, topic, Mode.AT_LEAST_ONCE, TOTAL, CRASH_AT);

        assertThat(o.lost()).as("потерь нет (at-least-once): %s", o).isZero();
        assertThat(o.duplicates()).as("одна повторная доставка: %s", o).isEqualTo(1);
        assertThat(o.effects()).as("дубль доставлен И обработан — два эффекта: %s", o)
                .isEqualTo(TOTAL + 1);
    }

    /**
     * 3) effectively-once: process -> commit + идемпотентность (маркер).
     *    Повторная доставка ЕСТЬ (транспорт at-least-once), но бизнес-
     *    эффект — ровно total: дубль погашен.
     */
    @Test
    void effectivelyOnce_idempotentProcessing_oneEffectPerEvent() throws Exception {
        String topic = "lab-eo-" + runId();
        createTopic(topic);

        Outcome o = new PlainConsumerScenarios().run(
                bootstrap, topic, Mode.EFFECTIVELY_ONCE, TOTAL, CRASH_AT);

        assertThat(o.lost()).as("потерь нет: %s", o).isZero();
        assertThat(o.duplicates()).as("повторная доставка всё же есть: %s", o).isEqualTo(1);
        assertThat(o.effects())
                .as("бизнес-эффект ровно один на запись (маркер eventId): %s", o)
                .isEqualTo(TOTAL);
    }

    /**
     * 4) exactly-once v2 (Kafka Streams): «краш» внутри транзакции —
     *    abort, задача восстанавливается с последнего commit'а. В output
     *    (read_committed) ровно total уникальных записей: потерь нет,
     *    дублей нет; часть записей по входу переработана заново.
     */
    @Test
    void eosStreams_crashInsideTransaction_exactlyOnceOutput() throws Exception {
        String input = "lab-eos-in-" + runId();
        String output = "lab-eos-out-" + runId();
        createTopic(input);
        createTopic(output);

        StreamsEosScenario.Outcome o = new StreamsEosScenario().run(bootstrap, input, output,
                "lab-eos-app-" + runId(), TOTAL, CRASH_AT,
                java.nio.file.Files.createTempDirectory("eos-test"));

        assertThat(o.crashed()).as("краш в транзакции действительно был").isTrue();
        assertThat(o.outputRecords())
                .as("в output ровно total записей (read_committed): %s", o)
                .isEqualTo(TOTAL);
        assertThat(o.outputUnique()).as("без дублей: %s", o).isEqualTo(TOTAL);
        assertThat(o.reprocessed())
                .as("абортнутый хвост переработан заново (>= 1 записи): %s", o)
                .isGreaterThanOrEqualTo(1);
    }

    // ============================ хелперы ============================

    private static String runId() {
        return java.util.UUID.randomUUID().toString().substring(0, 8);
    }

    private static void createTopic(String topic) {
        try (Admin admin = Admin.create(Map.of("bootstrap.servers", bootstrap))) {
            admin.createTopics(List.of(new NewTopic(topic, 3, (short) 1)))
                    .all().get(30, TimeUnit.SECONDS);
        } catch (Exception e) {
            throw new AssertionError("cannot create topic " + topic, e);
        }
    }
}
