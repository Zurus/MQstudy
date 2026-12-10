package com.example.mq.exactlyoncelab.lab;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Properties;
import java.util.UUID;

/**
 * Этап 13: оркестратор лабы — прогоняет все 4 сценария против живого Kafka
 * и печатает итоговую таблицу.
 *
 * <pre>
 *  Сценарий        краш между            потеря   дубли     бизнес-эффекты
 *  ────────────────────────────────────────────────────────────────────────
 *  1 at-most-once   commit  и process       да      нет          total-1
 *  2 at-least-once  process и commit        нет      да          total+1 (!)
 *  3 eff.-once      process и commit        нет     (доставка)     total
 *  4 EOS (Streams)  внутри транзакции       нет     (вход, невидим) total
 * </pre>
 *
 * <p>Вывод-инсайт: at-least-once ДОСТАВЛЯЕТ дубли, и только идемпотентная
 * обработка (3) или транзакционная топология (4) дают ровно один эффект.
 * «Exactly-once» Kafka — это свойство топологии Kafka->Kafka, а не магия,
 * снимающая идемпотентность в бизнес-коде за пределами Kafka (см. README).
 */
public final class LabRunner {

    private static final Logger log = LoggerFactory.getLogger(LabRunner.class);

    /**
     * Прогоняет лабу.
     *
     * @param records  записей в каждом сценарии;
     * @param crashAt  на какой записи «крах» (1-based, меньше records).
     */
    public void run(String bootstrap, int records, int crashAt) throws Exception {
        String run = UUID.randomUUID().toString().substring(0, 8);
        String am = "lab-am-" + run;
        String al = "lab-al-" + run;
        String eo = "lab-eo-" + run;
        String in = "lab-eos-in-" + run;
        String out = "lab-eos-out-" + run;

        createTopics(bootstrap, List.of(
                new NewTopic(am, 3, (short) 1),
                new NewTopic(al, 3, (short) 1),
                new NewTopic(eo, 3, (short) 1),
                new NewTopic(in, 3, (short) 1),
                new NewTopic(out, 3, (short) 1)));

        log.info("=== exactly-once lab: bootstrap={}, records={}, crashAt={} ===",
                bootstrap, records, crashAt);

        PlainConsumerScenarios plain = new PlainConsumerScenarios();
        PlainConsumerScenarios.Outcome am1 = plain.run(bootstrap, am,
                PlainConsumerScenarios.Mode.AT_MOST_ONCE, records, crashAt);
        PlainConsumerScenarios.Outcome al2 = plain.run(bootstrap, al,
                PlainConsumerScenarios.Mode.AT_LEAST_ONCE, records, crashAt);
        PlainConsumerScenarios.Outcome eo3 = plain.run(bootstrap, eo,
                PlainConsumerScenarios.Mode.EFFECTIVELY_ONCE, records, crashAt);

        Path stateDir = Files.createTempDirectory("eos-lab-" + run).toAbsolutePath();
        StreamsEosScenario eos = new StreamsEosScenario();
        StreamsEosScenario.Outcome streams4 = eos.run(bootstrap, in, out,
                "lab-eos-app-" + run, records, crashAt, stateDir);

        log.info("================ SUMMARY ================");
        log.info("1. at-most-once      : {}", am1);
        log.info("2. at-least-once     : {}", al2);
        log.info("3. effectively-once  : {}", eo3);
        log.info("4. EOS (Streams v2)  : {}", streams4);
        log.info("==========================================");
    }

    private static void createTopics(String bootstrap, List<NewTopic> topics) {
        Properties props = new Properties();
        props.put("bootstrap.servers", bootstrap);
        try (Admin admin = Admin.create(props)) {
            admin.createTopics(topics).all().get(30, java.util.concurrent.TimeUnit.SECONDS);
        } catch (Exception e) {
            // темы могли существовать ранее — не критично
            log.warn("createTopics: {}", e.getMessage());
        }
    }
}
