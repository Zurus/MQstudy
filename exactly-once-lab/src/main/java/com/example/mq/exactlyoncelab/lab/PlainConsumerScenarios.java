package com.example.mq.exactlyoncelab.lab;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/**
 * Этап 13: plain consumer'ы — три «ручных» delivery semantics.
 *
 * <p>Каждый сценарий: в топик записано {@code total} записей, consumer
 * обрабатывает их, в момент {@code crashAt} происходит «краш» (см.
 * {@link CrashException}), consumer «запускается заново» (новый инстанс с тем
 * же group id — offsets уже в брокере) и дочищает остаток.
 *
 * <pre>
 *  AT_MOST_ONCE      commit -> process
 *                    краш ПОСЛЕ commit, ДО process  => запись ПОТЕРЯНА
 *
 *  AT_LEAST_ONCE     process -> commit
 *                    краш ПОСЛЕ process, ДО commit  => запись ПОВТОРЕНА
 *                    (наивная обработка: эффект исполнен 2 раза)
 *
 *  EFFECTIVELY_ONCE  process -> commit + ИДЕМПОТЕНТНАЯ обработка (маркер)
 *                    краш ПОСЛЕ process, ДО commit  => доставка повторена,
 *                    но бизнес-эффект — один (дубль погашен)
 * </pre>
 *
 * <p>Именно это различие читается в итоговой таблице лабы: transport-доставка
 * у всех трёх at-least-once (кроме первого), а бизнес-эффект ровно один —
 * только у effectively-once.
 */
public final class PlainConsumerScenarios {

    private static final Logger log = LoggerFactory.getLogger(PlainConsumerScenarios.class);
    private static final Duration POLL = Duration.ofMillis(500);
    private static final Duration SECOND_LIFE_LIMIT = Duration.ofSeconds(15);

    /** Как устроен цикл обработки. */
    public enum Mode {
        /** commit offset ДО обработки: потеря при краше. */
        AT_MOST_ONCE,
        /** process -> commit, обработка «наивная» (неидемпотентная): дубль эффектов. */
        AT_LEAST_ONCE,
        /** process -> commit, обработка идемпотентная (маркер eventId): эффектов ровно total. */
        EFFECTIVELY_ONCE
    }

    /**
     * @param total      сколько записей было опубликовано в топик;
     * @param delivered  сколько записей consumer получил суммарно (обе «жизни»);
     * @param effects    сколько раз исполнились бизнес-эффекты;
     * @param lost       записей, так и не обработанных (total - уникальных обработок);
     * @param duplicates повторные доставки (delivered - total).
     */
    public record Outcome(int total, int delivered, int effects, int lost, int duplicates) {
        @Override
        public String toString() {
            return String.format("total=%d delivered=%d effects=%d lost=%d duplicates=%d",
                    total, delivered, effects, lost, duplicates);
        }
    }

    /**
     * Публикует {@code total} записей в {@code topic} и прогоняет сценарий
     * с крашем на {@code crashAt}-й записи.
     */
    public Outcome run(String bootstrap, String topic, Mode mode, int total, int crashAt) throws Exception {
        produce(bootstrap, topic, total);

        String group = "lab-" + mode.name().toLowerCase() + "-" + topic;
        // «первая жизнь»: обработка до краша
        Counters first = consume(bootstrap, group, topic, mode, crashAt, false);
        if (!first.crashed) {
            throw new IllegalStateException(
                    "crash at " + crashAt + " was not triggered (processed only "
                            + first.delivered + " records)");
        }
        log.info("[{}] crash simulated: processed={} effects={} (commit state: {})",
                mode, first.delivered, first.effects,
                mode == Mode.AT_MOST_ONCE ? "offset уже закоммичен, effect нет"
                        : "effect уже выполнен, offset не закоммичен");
        // «вторая жизнь»: новый consumer, тот же group id (как после рестарта процесса)
        Counters second = consume(bootstrap, group, topic, mode, -1, true);

        int delivered = first.delivered + second.delivered;
        int effects = first.effects + second.effects;
        // lost: записей, которые не были обработаны даже один раз
        // (at-most-once: одна потеряна между commit и process)
        int lost = Math.max(0, total - delivered);
        int duplicates = Math.max(0, delivered - total);
        Outcome outcome = new Outcome(total, delivered, effects, lost, duplicates);
        log.info("[{}] result: {}", mode, outcome);
        return outcome;
    }

    // ==================== детали ====================

    private record Counters(int delivered, int effects, boolean crashed) {
    }

    /**
     * Цикл чтения одной «жизни» consumer'а. {@code crashAt < 0} — краш
     * невозможен (вторая жизнь), читаем до конца топика (пустые polli).
     */
    private Counters consume(String bootstrap, String group, String topic,
                             Mode mode, int crashAt, boolean secondLife) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, group);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false); // offsets только руками
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_uncommitted");

        int delivered = 0;
        int effects = 0;
        boolean crashed = false;
        Set<String> seen = new HashSet<>(); // маркеры для EFFECTIVELY_ONCE
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(topic));
            long emptyPolls = 0;
            long start = System.nanoTime();
            while (true) {
                if (secondLife
                        && System.nanoTime() - start > TimeUnit.SECONDS.toNanos(SECOND_LIFE_LIMIT.toSeconds())) {
                    break; // защита от зависания: остаток должен быть пустым
                }
                ConsumerRecords<String, String> records = consumer.poll(POLL);
                if (records.isEmpty()) {
                    if (secondLife && ++emptyPolls >= 5) {
                        break; // 5 пустых поллов (~2.5 с) — топик прочитан
                    }
                    continue;
                }
                emptyPolls = 0;
                for (ConsumerRecord<String, String> r : records) {
                    if (mode == Mode.AT_MOST_ONCE) {
                        // commit ПЕРЕД обработкой (антипаттерн, но он и есть
                        // at-most-once): crash после commit — запись потеряна
                        commit(consumer, r);
                        if (!secondLife && delivered + 1 == crashAt) {
                            crashed = true;
                            throw new CrashException("at-most-once: commit done, process not done");
                        }
                        delivered++;
                        effects++; // «наивный» эффект
                    } else {
                        // process -> (краш) -> commit
                        delivered++;
                        if (mode == Mode.EFFECTIVELY_ONCE) {
                            if (seen.add(r.value())) {
                                effects++; // эффект только при ПЕРВОМ появлении eventId
                            }
                        } else {
                            effects++; // дубль = второй эффект (неидемпотентно)
                        }
                        if (!secondLife && delivered == crashAt) {
                            crashed = true;
                            throw new CrashException(
                                    "at-least-once: effect done, offset not committed");
                        }
                        commit(consumer, r);
                    }
                }
            }
        }
        return new Counters(delivered, effects, crashed);
    }

    private static void commit(KafkaConsumer<String, String> consumer, ConsumerRecord<String, String> r) {
        consumer.commitSync(Map.of(
                new TopicPartition(r.topic(), r.partition()),
                new OffsetAndMetadata(r.offset() + 1)));
    }

    private static void produce(String bootstrap, String topic, int total) throws Exception {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            for (int i = 0; i < total; i++) {
                ProducerRecord<String, String> rec =
                        new ProducerRecord<>(topic, "key-" + (i % 3), "event-" + i);
                RecordMetadata md = producer.send(rec).get(10, TimeUnit.SECONDS);
                if (i == 0 || i == total - 1) {
                    log.info("produced {} -> {}-{}@{}", rec.value(), topic, md.partition(), md.offset());
                }
            }
            producer.flush();
        }
    }
}
