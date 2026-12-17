package com.example.mq.tasks.test;

import com.example.mq.common.KafkaConstants;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.ConsumerGroupDescription;
import org.apache.kafka.clients.admin.MemberDescription;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.ConsumerGroupState;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;

/**
 * «Голые» Kafka-клиенты тестов заданий — проверка результата НАПРЯМУЮ на
 * брокере, а не через REST сервисов (записи в теме/партиции, consumer
 * groups, committed offsets, DLT-темы).
 *
 * <p>Модель тестов (docs/learning-prompts.md): REST — только как ВХОД
 * (POST /api/orders), результат читается напрямую:
 * <ul>
 *   <li>записи темы — «голым» {@link KafkaConsumer} (scratch-группы
 *       {@code taskNN-verify-*} не пересекаются с группами сервисов);</li>
 *   <li>партиции/offsets/группы — {@link Admin} (describeTopics,
 *       listConsumerGroupOffsets, describeGroups).</li>
 * </ul>
 *
 * <p>Все клиенты закрывай try-with-resources (или в {@code @AfterAll}).
 */
public final class KafkaOps {

    private KafkaOps() {
    }

    // ============================ клиенты ============================

    /** {@link Admin} (describeTopics / listConsumerGroupOffsets / describeGroups). */
    public static Admin admin(String bootstrapServers) {
        return Admin.create(Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers));
    }

    /** «Голый» producer: String key/value, acks=all (запись подтверждена всеми влидерами). */
    public static Producer<String, String> producer(String bootstrapServers) {
        Map<String, Object> cfg = new HashMap<>();
        cfg.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        cfg.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        cfg.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        cfg.put(ProducerConfig.ACKS_CONFIG, "all");
        return new KafkaProducer<>(cfg);
    }

    /**
     * «Голый» consumer: auto-commit ВЫКЛ, offset-reset=earliest
     * (scratch-группа читает тему с начала).
     */
    public static KafkaConsumer<String, String> consumer(String bootstrapServers, String group) {
        Map<String, Object> cfg = new HashMap<>();
        cfg.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        cfg.put(ConsumerConfig.GROUP_ID_CONFIG, group);
        cfg.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        cfg.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        cfg.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        cfg.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        return new KafkaConsumer<>(cfg);
    }

    // ============================ producer ============================

    /** Отправить запись (partition — по key, как у сервисных publisher'ов). */
    public static RecordMetadata send(Producer<String, String> producer,
                                      String topic, String key, String value) {
        try {
            return producer.send(new ProducerRecord<>(topic, key, value))
                    .get(10, TimeUnit.SECONDS);
        } catch (Exception e) {
            throw new IllegalStateException(
                    "не удалось отправить запись в " + topic, e);
        }
    }

    /**
     * Отправить запись с явными заголовками (партиция — по key, как у
     * сервисных publisher'ов).
     */
    public static RecordMetadata send(Producer<String, String> producer,
                                      String topic, String key, String value,
                                      Map<String, String> headers) {
        ProducerRecord<String, String> record = new ProducerRecord<>(topic, key, value);
        if (headers != null) {
            headers.forEach((name, v) ->
                    record.headers().add(name, v == null ? null : v.getBytes(StandardCharsets.UTF_8)));
        }
        try {
            return producer.send(record).get(10, TimeUnit.SECONDS);
        } catch (Exception e) {
            throw new IllegalStateException(
                    "не удалось отправить запись в " + topic, e);
        }
    }

    /**
     * Отправить запись в ЯВНУЮ партицию с явными заголовками
     * (poison-записи, «следующая запись той же партиции» и т.п.).
     */
    public static RecordMetadata send(Producer<String, String> producer,
                                      String topic, Integer partition, String key, String value,
                                      Map<String, String> headers) {
        ProducerRecord<String, String> record = new ProducerRecord<>(topic, partition, key, value);
        headers.forEach((name, v) ->
                record.headers().add(name, v == null ? null : v.getBytes(StandardCharsets.UTF_8)));
        try {
            return producer.send(record).get(10, TimeUnit.SECONDS);
        } catch (Exception e) {
            throw new IllegalStateException(
                    "не удалось отправить запись в " + topic + " (партиция " + partition + ")", e);
        }
    }

    // ============================ consumer ============================

    /**
     * Ждать первую запись темы, удовлетворяющую {@code match} (poll-цикл).
     *
     * @return запись или {@code null} по таймауту — тест сам утверждает
     *         с наводящим сообщением.
     */
    public static ConsumerRecord<String, String> awaitRecord(
            KafkaConsumer<String, String> consumer, String topic, Duration atMost,
            Predicate<ConsumerRecord<String, String>> match) {
        consumer.subscribe(List.of(topic));
        long deadline = System.nanoTime() + atMost.toNanos();
        while (System.nanoTime() < deadline) {
            for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofMillis(500))) {
                if (match.test(record)) {
                    return record;
                }
            }
        }
        return null;
    }

    /**
     * Ждать, пока в теме появятся записи со ВСЕМИ ключами из {@code keys}
     * (poll-цикл; дубли — первая запись на ключ).
     *
     * @return key -> первая запись (может быть меньше, чем {@code keys}, —
     *         по таймауту).
     */
    public static Map<String, ConsumerRecord<String, String>> collect(
            KafkaConsumer<String, String> consumer, String topic, Set<String> keys,
            Duration atMost) {
        consumer.subscribe(List.of(topic));
        Map<String, ConsumerRecord<String, String>> found = new HashMap<>();
        long deadline = System.nanoTime() + atMost.toNanos();
        while (System.nanoTime() < deadline && found.size() < keys.size()) {
            for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofMillis(500))) {
                if (record.key() != null && keys.contains(record.key())) {
                    found.putIfAbsent(record.key(), record);
                }
            }
        }
        return found;
    }

    // ============================ admin: темы, партиции ============================

    /** Число партиций темы; {@code -1}, если тема не существует. */
    public static int partitionCount(Admin admin, String topic) {
        try {
            Map<String, TopicDescription> described =
                    admin.describeTopics(Set.of(topic)).all().get(10, TimeUnit.SECONDS);
            TopicDescription description = described.get(topic);
            return description == null ? -1 : description.partitions().size();
        } catch (Exception e) {
            return -1; // UnknownTopicOrPartition — тема не существует
        }
    }

    /** end-offset'ы всех партиций темы (тема обязана существовать). */
    public static Map<TopicPartition, Long> endOffsets(Admin admin, String topic) {
        Set<TopicPartition> partitions = partitionsOf(admin, topic);
        Map<TopicPartition, OffsetSpec> specs = new HashMap<>();
        partitions.forEach(tp -> specs.put(tp, OffsetSpec.latest()));
        try {
            Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> infos =
                    admin.listOffsets(specs).all().get(10, TimeUnit.SECONDS);
            Map<TopicPartition, Long> result = new HashMap<>();
            infos.forEach((tp, info) -> result.put(tp, info.offset()));
            return result;
        } catch (Exception e) {
            throw new IllegalStateException(
                    "не удалось прочитать end-offset'ы темы " + topic, e);
        }
    }

    private static Set<TopicPartition> partitionsOf(Admin admin, String topic) {
        int count = partitionCount(admin, topic);
        if (count < 0) {
            throw new IllegalStateException("тема " + topic + " не существует на брокере");
        }
        Set<TopicPartition> partitions = new HashSet<>();
        for (int i = 0; i < count; i++) {
            partitions.add(new TopicPartition(topic, i));
        }
        return partitions;
    }

    // ============================ admin: offsets, группы ============================

    /**
     * Committed offsets группы по теме (listConsumerGroupOffsets). Партиции
     * без закоммиченного offset НЕ входят в карту.
     */
    public static Map<TopicPartition, Long> committedOffsets(Admin admin, String group,
                                                             String topic) {
        Map<TopicPartition, Long> result = new HashMap<>();
        allCommitted(admin, group).forEach((tp, offset) -> {
            if (tp.topic().equals(topic) && offset != null) {
                result.put(tp, offset);
            }
        });
        return result;
    }

    /** Все committed offsets группы (все темы). Группы нет — пустая карта. */
    private static Map<TopicPartition, Long> allCommitted(Admin admin, String group) {
        try {
            Map<TopicPartition, Long> result = new HashMap<>();
            admin.listConsumerGroupOffsets(group)
                    .partitionsToOffsetAndMetadata().get(10, TimeUnit.SECONDS)
                    .forEach((tp, om) -> {
                        if (om != null) {
                            result.put(tp, om.offset());
                        }
                    });
            return result;
        } catch (ExecutionException e) {
            if (isGroupNotFound(e)) {
                return Map.of(); // группы ещё нет — committed offsets отсутствуют
            }
            throw new IllegalStateException(
                    "не удалось прочитать committed offsets группы " + group, e);
        } catch (Exception e) {
            throw new IllegalStateException(
                    "не удалось прочитать committed offsets группы " + group, e);
        }
    }

    private static boolean isGroupNotFound(ExecutionException e) {
        Throwable cause = e.getCause();
        return cause != null && ("GroupIdNotFoundException".equals(cause.getClass().getSimpleName())
                || "GroupNotFoundException".equals(cause.getClass().getSimpleName()));
    }

    /**
     * Суммарный lag группы по теме (end − committed по всем партициям).
     *
     * @return lag или {@code null}, если тема не существует или committed
     *         offsets ещё нет (группа ещё не работала).
     */
    public static Long totalLag(Admin admin, String group, String topic) {
        Map<TopicPartition, Long> ends;
        try {
            ends = endOffsets(admin, topic);
        } catch (IllegalStateException e) {
            return null;
        }
        Map<TopicPartition, Long> committed = allCommitted(admin, group);
        long total = 0;
        for (Map.Entry<TopicPartition, Long> entry : ends.entrySet()) {
            Long offset = committed.get(entry.getKey());
            if (offset == null) {
                return null; // партиция ещё не закоммичена — lag не определён
            }
            total += Math.max(0, entry.getValue() - offset);
        }
        return total;
    }

    /** Статус consumer group (STABLE/EMPTY/...); {@code null}, если группы нет. */
    public static ConsumerGroupState groupState(Admin admin, String group) {
        try {
            Map<String, org.apache.kafka.common.KafkaFuture<ConsumerGroupDescription>> described =
                    admin.describeConsumerGroups(Set.of(group)).describedGroups();
            var future = described.get(group);
            if (future == null) {
                return null;
            }
            ConsumerGroupDescription description = future.get(10, TimeUnit.SECONDS);
            return description == null ? null : description.state();
        } catch (ExecutionException e) {
            return null; // группы нет (GroupIdNotFoundException)
        } catch (Exception e) {
            throw new IllegalStateException(
                    "не удалось описать consumer group " + group, e);
        }
    }

    /** consumerId -> множество партиций, назначенных member'у (assignment). */
    public static Map<String, Set<TopicPartition>> memberAssignments(Admin admin, String group) {
        try {
            Map<String, org.apache.kafka.common.KafkaFuture<ConsumerGroupDescription>> described =
                    admin.describeConsumerGroups(Set.of(group)).describedGroups();
            var future = described.get(group);
            if (future == null) {
                return Map.of();
            }
            ConsumerGroupDescription description = future.get(10, TimeUnit.SECONDS);
            if (description == null) {
                return Map.of();
            }
            Map<String, Set<TopicPartition>> result = new HashMap<>();
            for (MemberDescription member : description.members()) {
                result.put(member.consumerId(), member.assignment().topicPartitions());
            }
            return result;
        } catch (ExecutionException e) {
            return Map.of(); // группы нет
        } catch (Exception e) {
            throw new IllegalStateException(
                    "не удалось описать consumer group " + group, e);
        }
    }

    // ============================ записи ============================

    /** Значение заголовка записи (null, если заголовка нет). */
    public static String header(ConsumerRecord<?, ?> record, String name) {
        Header header = record.headers().lastHeader(name);
        if (header == null || header.value() == null) {
            return null;
        }
        return new String(header.value(), StandardCharsets.UTF_8);
    }

    /**
     * Есть ли в теме запись с заданным key и x-event-type (poll на данном
     * consumer'е до ~3 с; для {@link Wait#untilTrue}).
     */
    public static boolean hasEvent(KafkaConsumer<String, String> consumer, String topic,
                                   String type, String key) {
        consumer.subscribe(List.of(topic));
        long deadline = System.nanoTime() + Duration.ofSeconds(3).toNanos();
        while (System.nanoTime() < deadline) {
            for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofMillis(300))) {
                if (key.equals(record.key())
                        && type.equals(header(record, KafkaConstants.EVENT_TYPE_HEADER))) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * Прочитать ВСЕ записи темы (с начала, собственный reader) до «успокоения»:
     * нет новых записей ~1 с подряд или исчерпан {@code maxWait}. Для ассертов
     * «ровно N» — возможные дубли к этому моменту уже опубликованы.
     */
    public static List<ConsumerRecord<String, String>> readAllSettled(String bootstrap, String topic,
                                                                      String groupId, Duration maxWait) {
        try (KafkaConsumer<String, String> consumer = consumer(bootstrap, groupId)) {
            consumer.subscribe(List.of(topic));
            List<ConsumerRecord<String, String>> all = new ArrayList<>();
            long deadline = System.nanoTime() + maxWait.toNanos();
            while (System.nanoTime() < deadline) {
                ConsumerRecords<String, String> batch = consumer.poll(Duration.ofMillis(500));
                for (ConsumerRecord<String, String> record : batch) {
                    all.add(record);
                }
                if (batch.isEmpty()) {
                    try {
                        Thread.sleep(1000); // «успокоение»: даём дублям появиться
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        break;
                    }
                    ConsumerRecords<String, String> second =
                            consumer.poll(Duration.ofMillis(500));
                    for (ConsumerRecord<String, String> record : second) {
                        all.add(record); // вторая партия тоже в результат
                    }
                    if (second.isEmpty()) {
                        break;
                    }
                }
            }
            return all;
        }
    }
}
