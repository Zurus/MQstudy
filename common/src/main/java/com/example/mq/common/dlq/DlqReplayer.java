package com.example.mq.common.dlq;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

/**
 * Этап 8C: безопасный replay из DLT (и инспекция DLT) для одного DLT-топика.
 *
 * <p>Механика:
 * <ul>
 *   <li>{@link #list(int)} — читает DLT-топик «голым» consumer'ом. Группа
 *       — одноразовая ({@code dlq-inspect-<uuid>}), поэтому чтение НИЧЕГО не
 *       сдвигает в основной consumer group сервиса и в log-only DLT-группе;
 *       auto.offset.reset=earliest — считываем всё, что в DLT сейчас есть.</li>
 *   <li>{@link #replay(Collection)} — перепубликует выбранные записи в
 *       ИСХОДНЫЙ топик (заголовок x-dl-source-topic) с исходным key, value
 *       и заголовками события. Ключевое свойство: eventId в теле НЕ
 *       меняется, а все consumer'ы идемпотентны по eventId (этапы 6/8B) —
 *       поэтому replay:
 *       <ul>
 *         <li>обработанное событие (первая обработка прошла успешно, но
 *             запись осталась в DLT из-за краха ПОСЛЕ commit — редкий случай,
 *             например сбой ack) -> повторный no-op (метрика DUPLICATE);</li>
 *         <li>необработанное (RETRY_EXHAUSTED после устранения причины) ->
 *             обрабатывается ровно один раз;</li>
 *         <li>повторный replay той же записи -> снова no-op: дублей и
 *             повторных компенсаций нет (гарантия — маркер eventId +
 *             бизнес-ключи + статусные guard'ы, а не «одноразовость» replay).</li>
 *       </ul>
 *       Replay НЕ удаляет запись из DLT (Kafka-топик append-only): размер
 *       DLT не уменьшается после replay — это осознанно (запись остаётся
 *       аудиторским следом; см. README «Этап 8C», «Риски replay»).
 *   <li>{@link #size()} — количество записей в DLT (endOffset -
 *       beginningOffset по всем партициям) через AdminClient.</li>
 * </ul>
 *
 * <p>Память о replay'нутом (replayedEventIds) — в процессе: она нужна только
 * для ответа «replayed: true» в REST; безопасность replay НЕ зависит от неё
 * (идемпотентность consumer'ов), поэтому после рестарта сервиса повторный
 * replay снова безопасен.
 */
public class DlqReplayer implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(DlqReplayer.class);

    /** Сколько записей читать из DLT за один раз (list/replay «всех»). */
    public static final int MAX_BATCH = 200;

    private final String bootstrapServers;
    private final String dltTopic;
    private final KafkaTemplate<String, String> producer;
    private final DlqMetrics metrics;
    private final ObjectMapper json;
    private final Duration confirmTimeout;
    private final AdminClient admin;

    /** Записи, уже отправленные на replay этим процессом (см. класс-джавадок). */
    private final Set<String> replayedEventIds = ConcurrentHashMap.newKeySet();

    public DlqReplayer(String bootstrapServers,
                       String dltTopic,
                       KafkaTemplate<String, String> producer,
                       DlqMetrics metrics,
                       ObjectMapper json,
                       Duration confirmTimeout) {
        this.bootstrapServers = bootstrapServers;
        this.dltTopic = dltTopic;
        this.producer = producer;
        this.metrics = metrics;
        this.json = json;
        this.confirmTimeout = confirmTimeout;
        Map<String, Object> adminProps = new HashMap<>();
        adminProps.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        // default.api.timeout.ms >= request.timeout.ms (дефолт 30s) — иначе
        // ConfigException; 60s — с запасом (size() сам ждёт 5s)
        adminProps.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 60_000);
        this.admin = AdminClient.create(adminProps);
        // gauge mq.dlq.size читается на scrape — supplier обращается сюда
        metrics.registerDlqSize(dltTopic, this::safeSize);
    }

    // ============================ INSPECT ============================

    /** Все записи DLT (до MAX_BATCH, новые — сначала). */
    public List<DlqRecord> list() {
        return list(MAX_BATCH);
    }

    /** До {@code limit} записей DLT, новые — сначала. */
    public List<DlqRecord> list(int limit) {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "dlq-inspect-" + UUID.randomUUID());
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, true);
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, Math.max(1, limit));
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(dltTopic));
            long deadline = System.currentTimeMillis() + 5_000;
            int emptyPolls = 0;
            List<ConsumerRecord<String, String>> raw = new ArrayList<>();
            while (System.currentTimeMillis() < deadline && emptyPolls < 3 && raw.size() < limit) {
                ConsumerRecords<String, String> recs = consumer.poll(Duration.ofMillis(500));
                if (recs.isEmpty()) {
                    emptyPolls++;
                    continue;
                }
                emptyPolls = 0;
                for (ConsumerRecord<String, String> r : recs) {
                    raw.add(r);
                    if (raw.size() >= limit) {
                        break;
                    }
                }
            }
            List<DlqRecord> out = new ArrayList<>(raw.size());
            for (int i = raw.size() - 1; i >= 0; i--) { // новые — сначала
                out.add(DlqRecord.from(raw.get(i), json, dltTopic, replayedEventIds));
            }
            return out;
        }
    }

    /**
     * Сколько записей сейчас в DLT (все партиции). 0, если топик ещё не
     * создан; -1, если не удалось спросить брокера.
     */
    public long size() {
        try {
            var descs = admin.describeTopics(List.of(dltTopic)).allTopicNames().get(5, TimeUnit.SECONDS);
            var desc = descs.get(dltTopic);
            if (desc == null || desc.partitions().isEmpty()) {
                return 0L;
            }
            Map<org.apache.kafka.common.TopicPartition, org.apache.kafka.clients.admin.OffsetSpec> end =
                    new HashMap<>();
            Map<org.apache.kafka.common.TopicPartition, org.apache.kafka.clients.admin.OffsetSpec> begin =
                    new HashMap<>();
            for (org.apache.kafka.common.TopicPartitionInfo p : desc.partitions()) {
                org.apache.kafka.common.TopicPartition tp =
                        new org.apache.kafka.common.TopicPartition(dltTopic, p.partition());
                end.put(tp, org.apache.kafka.clients.admin.OffsetSpec.latest());
                begin.put(tp, org.apache.kafka.clients.admin.OffsetSpec.earliest());
            }
            var endOffsets = admin.listOffsets(end).all().get(5, TimeUnit.SECONDS);
            var beginOffsets = admin.listOffsets(begin).all().get(5, TimeUnit.SECONDS);
            long total = 0;
            for (var tp : end.keySet()) {
                long e = endOffsets.get(tp).offset();
                long b = beginOffsets.get(tp).offset();
                total += Math.max(0, e - b);
            }
            return total;
        } catch (Exception e) {
            // DLT-топик ещё не создан (мёртвых сообщений не было) — размер 0
            if (e.getCause() instanceof org.apache.kafka.common.errors.UnknownTopicOrPartitionException) {
                return 0L;
            }
            log.debug("Cannot get DLT size for {}: {}", dltTopic, e.getMessage());
            return -1L;
        }
    }

    private Long safeSize() {
        long s = size();
        return s < 0 ? null : s;
    }

    // ============================ REPLAY ============================

    /**
     * Replay: перепубликация записей DLT в исходный топик.
     *
     * @param eventIds точечный выбор по eventId (DlqRecord.eventId());
     *                 null/пусто — ВСЕ текущие записи DLT (до MAX_BATCH)
     * @return результат: сколько запрошено/реплицировано/упало
     */
    public ReplayResult replay(Collection<String> eventIds) {
        List<DlqRecord> all = list(MAX_BATCH);
        List<DlqRecord> selected = all;
        if (eventIds != null && !eventIds.isEmpty()) {
            selected = new ArrayList<>();
            for (DlqRecord r : all) {
                if (eventIds.contains(r.eventId())) {
                    selected.add(r);
                }
            }
        }
        metrics.recordReplayOperation();
        int republished = 0;
        List<String> failed = new ArrayList<>();
        for (DlqRecord r : selected) {
            try {
                String source = (r.sourceTopic() == null || r.sourceTopic().isBlank())
                        ? (dltTopic.endsWith(".dlt")
                                ? dltTopic.substring(0, dltTopic.length() - ".dlt".length())
                                : dltTopic)
                        : r.sourceTopic();
                ProducerRecord<String, String> out =
                        new ProducerRecord<>(source, r.key(), r.value());
                for (Header h : r.headers()) {
                    out.headers().add(h.key(), h.value());
                }
                producer.send(out).get(confirmTimeout.toMillis(), TimeUnit.MILLISECONDS);
                replayedEventIds.add(r.eventId());
                metrics.recordReplayMessage(dltTopic);
                republished++;
                log.info("Replay: record {} (type={}, reason={}) republished to {} (key={})",
                        r.eventId(), r.eventType(), r.reasonCode(), source, r.key());
            } catch (Exception e) {
                failed.add(r.eventId());
                log.error("Replay: failed to republish record {} to {}: {}",
                        r.eventId(), r.sourceTopic(), e.getMessage());
            }
        }
        if (selected.size() > 10) {
            log.warn("Replay: {} records republished at once (batch) — watch "
                    + "consumer load and idempotency metrics", selected.size());
        }
        return new ReplayResult(selected.size(), republished, failed, all);
    }

    @Override
    public void close() {
        try {
            admin.close();
        } catch (Exception e) {
            log.debug("Error closing AdminClient: {}", e.getMessage());
        }
    }

    public String dltTopic() {
        return dltTopic;
    }
}
