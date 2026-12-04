package com.example.mq.common.dlq;

import com.example.mq.common.KafkaConstants;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;

/**
 * Этап 8C: представление одной записи DLT (для REST-ответов и replay).
 *
 * <p>{@code value} и {@code headers} сохраняются полностью — из них
 * {@link DlqReplayer} собирает запись для повторной публикации (replay).
 * {@code eventId} — из тела (поле eventId JSON'а события); если тело не
 * JSON (INVALID_JSON-poison), идентификатором служит
 * {@code topic:offset} (уникален в DLT, подходит для выборки «именно эту
 * запись» и для повторного replay).
 */
public final class DlqRecord {

    private final String eventId;
    private final String eventType;
    private final String key;
    private final String reason;
    private final String sourceTopic;
    private final long timestamp;
    private final String value;
    private final List<Header> headers;
    private final boolean replayed;

    public DlqRecord(String eventId, String eventType, String key, String reason,
                     String sourceTopic, long timestamp, String value,
                     List<Header> headers, boolean replayed) {
        this.eventId = eventId;
        this.eventType = eventType;
        this.key = key;
        this.reason = reason;
        this.sourceTopic = sourceTopic;
        this.timestamp = timestamp;
        this.value = value;
        this.headers = headers;
        this.replayed = replayed;
    }

    /**
     * Собирает DlqRecord из записи DLT.
     *
     * @param replayedEventIds ids уже реплицированных записей (в памяти
     *                         процесса; после рестарта сбрасывается — повторный
     *                         replay безопасен и без этой памяти, см. README 8C)
     */
    public static DlqRecord from(ConsumerRecord<String, String> record,
                                 ObjectMapper json,
                                 String dltTopic,
                                 Set<String> replayedEventIds) {
        String eventId = extractEventId(record.value(), json);
        if (eventId == null) {
            eventId = record.topic() + ":" + record.offset();
        }
        String reason = header(record, KafkaConstants.DL_REASON_HEADER);
        String source = header(record, KafkaConstants.DL_SOURCE_TOPIC_HEADER);
        if (source == null || source.isBlank()) {
            // записи до этапа 8C не несли source-topic: DLT-топик всегда
            // «исходный + .dlt» — восстанавливаем по имени
            source = dltTopic.endsWith(".dlt")
                    ? dltTopic.substring(0, dltTopic.length() - ".dlt".length())
                    : dltTopic;
        }
        return new DlqRecord(
                eventId,
                header(record, KafkaConstants.EVENT_TYPE_HEADER),
                record.key(),
                reason,
                source,
                record.timestamp(),
                record.value(),
                copyHeaders(record),
                replayedEventIds != null && replayedEventIds.contains(eventId));
    }

    /** eventId из тела JSON (null, если тело не JSON или поля нет). */
    static String extractEventId(String value, ObjectMapper json) {
        if (value == null || value.isBlank()) {
            return null;
        }
        try {
            JsonNode node = json.readTree(value);
            JsonNode id = node.get("eventId");
            return id == null || id.isNull() ? null : id.asText();
        } catch (Exception e) {
            return null; // INVALID_JSON-poison — id назначит вызывающий
        }
    }

    /** Копия заголовков БЕЗ x-dl-* (это заголовки envelope'а DLT). */
    private static List<Header> copyHeaders(ConsumerRecord<String, String> record) {
        List<Header> out = new ArrayList<>();
        for (Header h : record.headers()) {
            if (!h.key().startsWith("x-dl-")) {
                out.add(new StaticHeader(h.key(), h.value()));
            }
        }
        return Collections.unmodifiableList(out);
    }

    private static String header(ConsumerRecord<String, String> record, String name) {
        Header h = record.headers().lastHeader(name);
        return h == null || h.value() == null ? null
                : new String(h.value(), StandardCharsets.UTF_8);
    }

    /** Простая неизменяемая запись заголовка (Header — интерфейс). */
    private record StaticHeader(String key, byte[] value) implements Header {
        @Override
        public String key() {
            return key;
        }

        @Override
        public byte[] value() {
            return value;
        }
    }

    // ============================ getters ============================

    public String eventId() {
        return eventId;
    }

    public String eventType() {
        return eventType;
    }

    public String key() {
        return key;
    }

    public String reason() {
        return reason;
    }

    /** Код причины (DlqReasons) — из заголовка x-dl-reason. */
    public String reasonCode() {
        return DlqReasons.codeOf(reason);
    }

    public String sourceTopic() {
        return sourceTopic;
    }

    public long timestamp() {
        return timestamp;
    }

    public String value() {
        return value;
    }

    public List<Header> headers() {
        return headers;
    }

    public boolean replayed() {
        return replayed;
    }
}
