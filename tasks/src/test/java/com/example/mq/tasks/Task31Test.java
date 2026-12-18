package com.example.mq.tasks;

import com.example.mq.exactlyoncelab.lab.PlainConsumerScenarios;
import com.example.mq.exactlyoncelab.lab.PlainConsumerScenarios.Mode;
import com.example.mq.exactlyoncelab.lab.PlainConsumerScenarios.Outcome;
import com.example.mq.exactlyoncelab.lab.StreamsEosScenario;
import com.example.mq.tasks.test.KafkaOps;
import com.example.mq.tasks.test.TaskContainers;
import com.example.mq.tasks.test.TestKafkaBroker;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIf;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Задача 31: Delivery Semantics Lab — 4 режима × «60 записей, crash
 * после 40-й, рестарт» (docs/learning-map.md, P11).
 *
 * <p>Наглядная РАЗНИЦА режимов (лаборатория exactly-once-lab):
 * <ol>
 *   <li><b>AT_MOST_ONCE</b> (commit ДО обработки): краш после commit,
 *       до process — запись ПОТЕРЯНА (lost=1, effects=59);</li>
 *   <li><b>AT_LEAST_ONCE</b> (process -> commit): краш после process,
 *       до commit — запись доставлена повторно (dups=1, effects=61);</li>
 *   <li><b>EFFECTIVELY_ONCE</b> (process -> commit + маркер eventId):
 *       повторная доставка есть, но бизнес-эффект — ровно 60 уникальных;</li>
 *   <li><b>EOS</b> (Kafka Streams, read_committed output): краш внутри
 *       транзакции — abort, хвост пересчитан; в output ровно 60
 *       уникальных записей (потерь нет, дублей нет).</li>
 * </ol>
 *
 * <p>Каждый сценарий — свежий топик (UUID-имя), 3 партиции.
 */
@Disabled("Задача 31 Delivery Semantics Lab: включите после выполнения (снять @Disabled — см. docs/learning-prompts.md)")
@Tag("task31")
@EnabledIf("com.example.mq.tasks.test.DockerCondition#isDockerAvailable")
class Task31Test {

    private static final int TOTAL = 60;
    private static final int CRASH_AT = 40;

    @AfterAll
    static void tearDown() {
        TaskContainers.close();
    }

    /** 1) at-most-once: краш между commit'ом и обработкой — запись потеряна. */
    @Test
    void atMostOnce_crashBetweenCommitAndProcess_losesRecord() throws Exception {
        String topic = "task31-am-" + runId();
        createTopic(topic);

        Outcome o = new PlainConsumerScenarios().run(
                bootstrap(), topic, Mode.AT_MOST_ONCE, TOTAL, CRASH_AT);

        assertThat(o.lost())
                .as("at-most-once: запись между commit и process ПОТЕРЯНА: %s", o)
                .isEqualTo(1);
        assertThat(o.duplicates()).as("повторов доставки нет: %s", o).isZero();
        assertThat(o.effects()).as("эффектов на одну запись меньше: %s", o)
                .isEqualTo(TOTAL - 1);
    }

    /** 2) at-least-once: краш между обработкой и commit'ом — дубль эффекта. */
    @Test
    void atLeastOnce_crashBetweenProcessAndCommit_deliversDuplicateEffect() throws Exception {
        String topic = "task31-al-" + runId();
        createTopic(topic);

        Outcome o = new PlainConsumerScenarios().run(
                bootstrap(), topic, Mode.AT_LEAST_ONCE, TOTAL, CRASH_AT);

        assertThat(o.lost()).as("потерь нет (at-least-once): %s", o).isZero();
        assertThat(o.duplicates()).as("одна повторная доставка: %s", o).isEqualTo(1);
        assertThat(o.effects()).as("дубль доставлен И обработан — два эффекта: %s", o)
                .isEqualTo(TOTAL + 1);
    }

    /** 3) effectively-once: повторная доставка, но бизнес-эффект один. */
    @Test
    void effectivelyOnce_idempotentProcessing_oneEffectPerEvent() throws Exception {
        String topic = "task31-eo-" + runId();
        createTopic(topic);

        Outcome o = new PlainConsumerScenarios().run(
                bootstrap(), topic, Mode.EFFECTIVELY_ONCE, TOTAL, CRASH_AT);

        assertThat(o.lost()).as("потерь нет: %s", o).isZero();
        assertThat(o.duplicates()).as("повторная доставка всё же есть: %s", o).isEqualTo(1);
        assertThat(o.effects())
                .as("бизнес-эффект ровно один на запись (маркер eventId): %s", o)
                .isEqualTo(TOTAL);
    }

    /** 4) EOS (Kafka Streams v2): ровно total уникальных записей в output. */
    @Test
    void eosStreams_crashInsideTransaction_exactlyOnceOutput() throws Exception {
        String input = "task31-eos-in-" + runId();
        String output = "task31-eos-out-" + runId();
        createTopic(input);
        createTopic(output);

        StreamsEosScenario.Outcome o = new StreamsEosScenario().run(
                bootstrap(), input, output,
                "task31-eos-app-" + runId(), TOTAL, CRASH_AT,
                java.nio.file.Files.createTempDirectory("task31-eos-state"));

        assertThat(o.crashed()).as("краш в транзакции действительно был: %s", o).isTrue();
        assertThat(o.outputRecords())
                .as("в output ровно total записей (read_committed): %s", o)
                .isEqualTo(TOTAL);
        assertThat(o.outputUnique()).as("без дублей: %s", o).isEqualTo(TOTAL);
        assertThat(o.reprocessed())
                .as("абортнутый хвост переработан заново (>= 1): %s", o)
                .isGreaterThanOrEqualTo(1);
    }

    // ============================ хелперы ============================

    private static String runId() {
        return UUID.randomUUID().toString().substring(0, 8);
    }

    private static String bootstrap() {
        return TaskContainers.kafka().bootstrapServers();
    }

    private static void createTopic(String topic) {
        try (Admin admin = KafkaOps.admin(bootstrap())) {
            admin.createTopics(List.of(new NewTopic(topic, 3, (short) 1)))
                    .all().get(30, TimeUnit.SECONDS);
        } catch (Exception e) {
            throw new AssertionError("cannot create topic " + topic, e);
        }
    }
}
