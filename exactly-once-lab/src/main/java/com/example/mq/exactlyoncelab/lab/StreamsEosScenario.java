package com.example.mq.exactlyoncelab.lab;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.file.Path;

/**
 * ЗАГЛУШКА (ветка learn, P5c): EOS-сценарий на Kafka Streams вырезан —
 * вернётся в задаче 31.
 *
 * <p>Эталон (тег reference/v1.0):
 * <pre>git show reference/v1.0:exactly-once-lab/src/main/java/com/example/mq/exactlyoncelab/lab/StreamsEosScenario.java</pre>
 *
 * <p>Было в эталоне: exactly-once v2 через Kafka Streams.
 * Топология: {@code input -> Processor -> output}. Processor считает
 * обработанные записи и на {@code crashAt}-й бросает
 * {@link CrashException}:
 * <ul>
 *   <li>задача (и её Kafka-транзакция) FAIL — валидатор транзакции
 *       abort'ит незакоммиченную часть, записи из абортнутой транзакции
 *       НЕВИСИМЫ для read_committed consumer'ов;</li>
 *   <li>Streams восстанавливает задачу с последнего commit'нутого
 *       offset'а (он закоммичен в ТОЙ ЖЕ транзакции, что и вывод)
 *       и перерабатывает абортнутый хвост заново;</li>
 *   <li>итог: в output ровно {@code total} уникальных записей — без
 *       потерь и без дублей, хотя на входе consumer'ом задачи записи
 *       были доставлены повторно.</li>
 * </ul>
 *
 * <p>Важно (эталон): {@code commit.interval.ms} маленький (по умолчанию
 * 300 с!) — иначе вся партия ушла бы в одну транзакцию и «краш»
 * был бы незаметен.
 *
 * <p>Заглушка сохраняет каркас ({@link Outcome});
 * любой вызов {@link #run} — UnsupportedOperationException («задача 31»).
 */
public final class StreamsEosScenario {

    private static final Logger log = LoggerFactory.getLogger(StreamsEosScenario.class);

    /**
     * @param total             записей в input;
     * @param outputRecords     записей в output в конце (read_committed);
     * @param outputUnique      уникальных значений в output;
     * @param reprocessed       сколько записей задача переработала после
     *                          восстановления (доставка на входе была
     *                          at-least-once, дубли погашены транзакцией);
     * @param crashed           «краш» действительно сработал.
     */
    public record Outcome(int total, int outputRecords, int outputUnique,
                          int reprocessed, boolean crashed) {
        @Override
        public String toString() {
            return String.format("total=%d output=%d unique=%d reprocessed=%d crashed=%s",
                    total, outputRecords, outputUnique, reprocessed, crashed);
        }
    }

    /**
     * Публикует {@code total} записей в {@code inputTopic}, поднимает
     * Streams-топологию (EOS v2, commit.interval малый), краш на
     * {@code crashAt}-й записи, читает output read_committed.
     */
    public Outcome run(String bootstrap, String inputTopic, String outputTopic,
                       String applicationId, int total, int crashAt, Path stateDir) throws Exception {
        // заглушка: produce + Streams (Processor с крашем) + чтение
        // read_committed — реализует студент в задаче 31
        log.warn("заглушка (ветка learn, P5c): EOS (Kafka Streams) — задача 31");
        throw new UnsupportedOperationException(
                "задача 31: exactly-once v2 через Kafka Streams (input -> Processor -> output, "
                        + "краш внутри транзакции, read_committed)");
    }
}
