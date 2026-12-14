package com.example.mq.exactlyoncelab.lab;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * ЗАГЛУШКА (ветка learn, P5c): оркестратор лабы вырезан —
 * вернётся в задаче 31.
 *
 * <p>Эталон (тег reference/v1.0):
 * <pre>git show reference/v1.0:exactly-once-lab/src/main/java/com/example/mq/exactlyoncelab/lab/LabRunner.java</pre>
 *
 * <p>Было в эталоне: прогон всех 4 сценариев против живого Kafka
 * (свежие топики lab-am/al/eo/eos-in/eos-out, producer acks=all,
 * plain consumer'ы + Kafka Streams) и итоговая таблица.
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
 * <p>Вывод-инсайт (эталон): at-least-once ДОСТАВЛЯЕТ дубли, и только
 * идемпотентная обработка (3) или транзакционная топология (4) дают
 * ровно один эффект. «Exactly-once» Kafka — свойство топологии
 * Kafka->Kafka, а не магия, снимающая идемпотентность в бизнес-коде
 * за пределами Kafka.
 *
 * <p>Заглушка сохраняет публичный API; любой вызов —
 * UnsupportedOperationException («задача 31»).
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
        // заглушка: сценарии в PlainConsumerScenarios / StreamsEosScenario
        log.warn("заглушка (ветка learn, P5c): exactly-once lab — задача 31 "
                + "(bootstrap={}, records={}, crashAt={})", bootstrap, records, crashAt);
        throw new UnsupportedOperationException(
                "задача 31: прогон 4 сценариев (plain consumer'ы + EOS Streams) с крашем на crashAt");
    }
}
