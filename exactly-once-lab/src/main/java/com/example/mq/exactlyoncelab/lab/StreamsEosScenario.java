package com.example.mq.exactlyoncelab.lab;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.processor.api.Processor;
import org.apache.kafka.streams.processor.api.ProcessorContext;
import org.apache.kafka.streams.processor.api.ProcessorSupplier;
import org.apache.kafka.streams.processor.api.Record;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.file.Path;
import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Этап 13: exactly-once v2 через Kafka Streams.
 *
 * <p>Топология: {@code input -> Processor -> output}. Processor считает
 * обработанные записи и на {@code crashAt}-й бросает {@link CrashException}:
 * <ul>
 *   <li>задача (и её Kafka-транзакция) FAIL — валидатор транзакции abort'ит
 *       незакоммиченную часть, записи из абортнутой транзакции НЕВИСИМЫ
 *       для read_committed consumer'ов;</li>
 *   <li>Streams восстанавливает задачу с последнего commit'нутого offset'а —
 *       он закоммичен в ТОЙ ЖЕ транзакции, что и вывод, — и перерабатывает
 *       абортнутый хвост заново;</li>
 *   <li>итог: в output ровно {@code total} уникальных записей — без потерь
 *       и без дублей, хотя на входе consumer'ом задачи записи были
 *       доставлены повторно.</li>
 * </ul>
 *
 * <p>Важно: {@code commit.interval.ms} маленький (по умолчанию 300 с!) —
 * иначе вся партия ушла бы в одну транзакцию и «краш» был бы незаметен.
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

    public Outcome run(String bootstrap, String inputTopic, String outputTopic,
                       String applicationId, int total, int crashAt, Path stateDir) throws Exception {
        produce(bootstrap, inputTopic, total);

        // Счётчики, общие для всех task'ов (processor'ы создаются по одному
        // на task, инстансы переживают рестарт task'а только через supplier).
        AtomicLong processedTotal = new AtomicLong();
        AtomicBoolean crashed = new AtomicBoolean(false);

        StreamsBuilder builder = new StreamsBuilder();
        KStream<String, String> stream = builder.stream(inputTopic);
        // новый processor API (org.apache.kafka.streams.processor.api, 3.x):
        // process() возвращает KStream — топология продолжает строиться
        stream.process(new ProcessorSupplier<String, String, String, String>() {
            @Override
            public Processor<String, String, String, String> get() {
                return new Processor<String, String, String, String>() {
                    private ProcessorContext<String, String> ctx;

                    @Override
                    public void init(ProcessorContext<String, String> context) {
                        this.ctx = context;
                    }

                    @Override
                    public void process(Record<String, String> record) {
                        long n = processedTotal.incrementAndGet();
                        if (!crashed.get() && n == crashAt) {
                            crashed.set(true);
                            log.info("[EOS] crash simulated at record #{} (task transaction will be aborted)", n);
                            throw new CrashException("eos: crash inside processor");
                        }
                        ctx.forward(record);
                    }

                    @Override
                    public void close() {
                        // ничего — состояние не используем
                    }
                };
            }
        }).to(outputTopic);

        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, applicationId);
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG,
                org.apache.kafka.common.serialization.Serdes.StringSerde.class);
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG,
                org.apache.kafka.common.serialization.Serdes.StringSerde.class);
        props.put(StreamsConfig.NUM_STREAM_THREADS_CONFIG, 1);
        props.put(StreamsConfig.STATE_DIR_CONFIG, stateDir.toString());
        // flush buffer транзакции сразу — не копим вывод «в памяти»
        props.put(StreamsConfig.CACHE_MAX_BYTES_BUFFERING_CONFIG, 0);
        // маленькое commit.interval: транзакции короткие, «краш» режет
        // маленький хвост (по умолчанию 300 с — вся партия в одной транзакции)
        props.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, 200);

        KafkaStreams streams = new KafkaStreams(builder.build(), props);
        try {
            streams.start();
            // ждём, пока read_committed output не достигнет total
            Outcome outcome = awaitOutput(bootstrap, outputTopic, total,
                    processedTotal, crashed, 120);
            log.info("[EOS] result: {}", outcome);
            return outcome;
        } finally {
            streams.close(Duration.ofSeconds(10));
        }
    }

    private Outcome awaitOutput(String bootstrap, String outputTopic, int total,
                                AtomicLong processedTotal, AtomicBoolean crashed,
                                int timeoutSeconds) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "lab-eos-reader-" + System.nanoTime());
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        Set<String> seen = new HashSet<>();
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(outputTopic));
            long start = System.nanoTime();
            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
                for (ConsumerRecord<String, String> r : records) {
                    seen.add(r.value());
                }
                if (seen.size() >= total) {
                    break;
                }
                if (System.nanoTime() - start > TimeUnit.SECONDS.toNanos(timeoutSeconds)) {
                    throw new IllegalStateException(
                            "EOS: expected " + total + " records in " + outputTopic
                                    + ", read " + seen.size() + " in " + timeoutSeconds + "s");
                }
            }
        }
        int reprocessed = (int) (processedTotal.get() - total);
        return new Outcome(total, seen.size(), seen.size(), Math.max(0, reprocessed), crashed.get());
    }

    private static void produce(String bootstrap, String topic, int total) throws Exception {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            for (int i = 0; i < total; i++) {
                producer.send(new ProducerRecord<>(topic, "key-" + (i % 3), "event-" + i))
                        .get(10, TimeUnit.SECONDS);
            }
            producer.flush();
            log.info("[EOS] produced {} records to {}", total, topic);
        }
    }
}
