package com.example.mq.common;

import com.example.mq.common.dlq.EventValidation;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;

import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

/**
 * Кодирование/декодирование событий в формате конверта (этап 8D).
 *
 * <p>Публикатор: {@link #encode(String, Object)} — событие-рекорд оборачивается
 * в конверт {@code {eventId, eventType, eventVersion, occurredAt,
 * correlationId, payload:{...}}} (схема самого события — в payload).
 *
 * <p>Consumer: {@link #decode(String, String)} -> {@link EventEnvelope};
 * затем {@link #validateEnvelope(EventEnvelope, String)} (контракт конверта)
 * и {@link #toEvent(EventEnvelope, Class)} (payload -> класс схемы).
 *
 * <p>Совместимость: decode понимает И новый конверт, И старый плоский JSON
 * (этапы 5-8C: поля в теле, без вложенного payload) — consumer'ы могут
 * обрабатывать «до»-8D-сообщения, уже лежащие в топиках/в DLQ.
 */
public class EventEnvelopeCodec {

    public static final String FIELD_EVENT_ID = "eventId";
    public static final String FIELD_EVENT_TYPE = "eventType";
    public static final String FIELD_EVENT_VERSION = "eventVersion";
    public static final String FIELD_OCCURRED_AT = "occurredAt";
    public static final String FIELD_CORRELATION_ID = "correlationId";
    public static final String FIELD_PAYLOAD = "payload";

    /**
     * Ошибка контракта/формата при декодировании. НЕ retryable: повтор
     * доставки той же записи ничего не изменит — pipeline отправляет запись
     * в DLQ сразу (INVALID_JSON / SCHEMA_VIOLATION).
     */
    public static class InvalidEventException extends RuntimeException {
        public InvalidEventException(String message) {
            super(message);
        }

        public InvalidEventException(String message, Throwable cause) {
            super(message, cause);
        }
    }

    /** Тестовый/сервисный mapper по умолчанию (как у сервисов). */
    public static ObjectMapper defaultMapper() {
        return new ObjectMapper()
                .registerModule(new JavaTimeModule())
                .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
                .disable(com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES);
    }

    private final ObjectMapper mapper;
    /** Lenient-копия: FAIL_ON_UNKNOWN_PROPERTIES off — старые/новые версии
     *  payload'а не ломают разбор (неизвестные поля игнорируются). */
    private final ObjectMapper lenient;
    /**
     * Этап 12: реестр JSON Schema. Если задан — encode() валидирует
     * payload по схеме (типа, версии) и ОТКЛОНЯЕТ несовместимое событие
     * ещё до публикации (producer-side reject). null — без валидации
     * (Rabbit-сервисы, unit-тесты).
     */
    private final com.example.mq.common.contract.EventSchemaRegistry schemaRegistry;

    public EventEnvelopeCodec(ObjectMapper mapper) {
        this(mapper, null);
    }

    /** Этап 12: с валидацией payload'а по JSON Schema при encode. */
    public EventEnvelopeCodec(ObjectMapper mapper,
                              com.example.mq.common.contract.EventSchemaRegistry schemaRegistry) {
        this.mapper = mapper;
        this.lenient = mapper.copy()
                .disable(com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES);
        this.schemaRegistry = schemaRegistry;
    }

    // ============================ ПРОДЮСЕР ============================

    /**
     * Оборачивает событие в конверт и сериализует.
     *
     * @param eventType заголовок x-event-type и поле конверта
     * @param event     событие-рекорд (класс схемы; eventVersion/eventId/
     *                  occurredAt/correlationId берутся из него)
     * @return JSON конверта
     */
    public String encode(String eventType, Object event) throws JsonProcessingException {
        ObjectNode payloadNode = (ObjectNode) mapper.valueToTree(event);
        // мета-поля живут в корне конверта — из payload их убираем,
        // чтобы формат был «конверт + только данные»
        payloadNode.remove(FIELD_EVENT_ID);
        payloadNode.remove(FIELD_EVENT_VERSION);
        payloadNode.remove(FIELD_OCCURRED_AT);
        payloadNode.remove(FIELD_CORRELATION_ID);
        // Этап 12: опциональное поле со значением null — отсутствует в JSON
        // (не "поле": null). Так «опционально» совпадает с JSON Schema
        // (поле либо нет, либо валидное), и legacy-сообщения c явными
        // null'ами читаются так же (consumer нормализует null -> отсутствует).
        List<String> nullFields = new ArrayList<>();
        payloadNode.fields().forEachRemaining(
                entry -> { if (entry.getValue().isNull()) { nullFields.add(entry.getKey()); } });
        nullFields.forEach(payloadNode::remove);
        ObjectNode root = mapper.createObjectNode();
        root.put(FIELD_EVENT_TYPE, eventType);
        if (event instanceof HasEventMeta meta) {
            if (meta.eventId() != null) {
                root.put(FIELD_EVENT_ID, meta.eventId().toString());
            }
            if (meta.eventVersion() != null) {
                root.put(FIELD_EVENT_VERSION, meta.eventVersion());
            }
            if (meta.occurredAt() != null) {
                root.put(FIELD_OCCURRED_AT, meta.occurredAt().toString());
            }
            if (meta.correlationId() != null) {
                root.put(FIELD_CORRELATION_ID, meta.correlationId());
            }
        }
        root.set(FIELD_PAYLOAD, payloadNode);
        // Этап 12: producer-side контракт — payload обязан проходить JSON
        // Schema СВОЕЙ версии ДО публикации. Несовместимое событие
        // (потеря обязательного поля, смена типа, значение вне enum)
        // отклоняется здесь (InvalidEventException) и не попадает в топик.
        if (schemaRegistry != null && event instanceof HasEventMeta meta
                && meta.eventVersion() != null) {
            var violations = schemaRegistry.validatePayload(
                    eventType, meta.eventVersion(), payloadNode);
            if (!violations.isEmpty()) {
                throw new InvalidEventException("payload violates JSON schema for "
                        + eventType + " v" + meta.eventVersion() + ": " + violations);
            }
        }
        return mapper.writeValueAsString(root);
    }

    /** Интерфейс «у события есть мета-поля конверта» (реализуют все события). */
    public interface HasEventMeta {
        UUID eventId();

        Integer eventVersion();

        Instant occurredAt();

        String correlationId();
    }

    // ============================ КОНСЬЮМЕР ============================

    /**
     * Разбирает тело записи в {@link EventEnvelope}.
     *
     * @param json            тело записи
     * @param headerEventType значение заголовка x-event-type (для legacy-записи
     *                        и как fallback, если eventType не в теле)
     * @throws InvalidEventException если тело не JSON/не объект или payload не объект
     */
    public EventEnvelope decode(String json, String headerEventType) {
        JsonNode root;
        try {
            root = mapper.readTree(json);
        } catch (JsonProcessingException e) {
            throw new InvalidEventException("not valid JSON: " + e.getOriginalMessage(), e);
        }
        if (root == null || !root.isObject()) {
            throw new InvalidEventException("event body is not a JSON object");
        }
        JsonNode payloadNode = root.get(FIELD_PAYLOAD);
        if (payloadNode != null && !payloadNode.isObject()) {
            throw new InvalidEventException("'payload' must be a JSON object");
        }
        if (payloadNode != null) {
            // конвертный формат: мета в корне, данные в payload
            String bodyType = nonBlank(textOrNull(root.get(FIELD_EVENT_TYPE)));
            return new EventEnvelope(
                    uuidOrNull(root.get(FIELD_EVENT_ID)),
                    bodyType != null ? bodyType : headerEventType,
                    intOrNull(root.get(FIELD_EVENT_VERSION)),
                    instantOrNull(root.get(FIELD_OCCURRED_AT)),
                    textOrNull(root.get(FIELD_CORRELATION_ID)),
                    payloadNode,
                    false);
        }
        // плоский legacy-формат (5-8C): payload = всё тело
        String bodyType = nonBlank(textOrNull(root.get(FIELD_EVENT_TYPE)));
        return new EventEnvelope(
                uuidOrNull(root.get(FIELD_EVENT_ID)),
                bodyType != null ? bodyType : headerEventType,
                intOrNull(root.get(FIELD_EVENT_VERSION)),
                instantOrNull(root.get(FIELD_OCCURRED_AT)),
                textOrNull(root.get(FIELD_CORRELATION_ID)),
                root,
                true);
    }

    /**
     * Проверка КОНТРАКТА КОНВЕРТА (общего для всех типов): обязательные
     * поля и согласованность eventType с заголовком x-event-type.
     *
     * @return null, если контракт соблюдён; иначе сообщение о нарушении
     *         (pipeline -> DLQ SCHEMA_VIOLATION)
     */
    public static String validateEnvelope(EventEnvelope env, String expectedType) {
        return EventValidation.first(
                EventValidation.required(FIELD_EVENT_ID, env.eventId()),
                (env.eventType() == null || env.eventType().isBlank())
                        ? "missing required field: " + FIELD_EVENT_TYPE
                        : null,
                env.eventType() != null && !env.eventType().isBlank() && !env.eventType().equals(expectedType)
                        ? "eventType mismatch: envelope says '" + env.eventType()
                                + "', x-event-type header says '" + expectedType + "'"
                        : null,
                EventValidation.required(FIELD_OCCURRED_AT, env.occurredAt()));
    }

    /**
     * Преобразует payload в класс схемы consumer'а.
     *
     * <p>Конверт: мета-поля eventId/eventVersion/occurredAt/correlationId
     * «складываются» внутрь payload (класс схемы ждёт их в себе).
     * Legacy: payload уже = всё тело, преобразуем как есть.
     *
     * @throws JsonProcessingException если payload не соответствует классу
     *         (сломанная/чужая схема — pipeline -> DLQ SCHEMA_VIOLATION)
     */
    @SuppressWarnings("unchecked")
    public <T> T toEvent(EventEnvelope env, Class<T> target) throws JsonProcessingException {
        if (env.legacy()) {
            return lenient.treeToValue(env.payload(), target);
        }
        ObjectNode merged = (ObjectNode) env.payload().deepCopy();
        if (env.eventId() != null) {
            merged.put(FIELD_EVENT_ID, env.eventId().toString());
        }
        merged.put(FIELD_EVENT_VERSION, env.effectiveVersion());
        if (env.occurredAt() != null) {
            merged.put(FIELD_OCCURRED_AT, env.occurredAt().toString());
        }
        if (env.correlationId() != null) {
            merged.put(FIELD_CORRELATION_ID, env.correlationId());
        }
        return lenient.treeToValue(merged, target);
    }

    // ============================ HELPERS ============================

    private static String textOrNull(JsonNode node) {
        return (node == null || node.isNull()) ? null : node.asText();
    }

    private static String nonBlank(String s) {
        return (s == null || s.isBlank()) ? null : s;
    }

    private static Integer intOrNull(JsonNode node) {
        if (node == null || node.isNull()) {
            return null;
        }
        if (node.isInt() || node.isLong()) {
            return (int) node.asLong();
        }
        // строка-цифра ("3") терпим, мусор — null (откроет SCHEMA_VIOLATION ниже)
        try {
            return node.isTextual() ? Integer.valueOf(node.asText().trim()) : null;
        } catch (NumberFormatException e) {
            return null;
        }
    }

    private static UUID uuidOrNull(JsonNode node) {
        String s = nonBlank(textOrNull(node));
        if (s == null) {
            return null;
        }
        try {
            return UUID.fromString(s);
        } catch (IllegalArgumentException e) {
            return null; // не UUID -> required-проверка не спасёт (не null),
                         // но treeToValue/обработчики отклонят как SCHEMA_VIOLATION
        }
    }

    private static Instant instantOrNull(JsonNode node) {
        if (node == null || node.isNull()) {
            return null;
        }
        // Числовой timestamp (mapper без WRITE_DATES_AS_TIMESTAMPS=off:
        // Jackson пишет java.time.Instant как double «секунды.нано») —
        // такой occurredAt мог попасть в топик от старьего producer'а;
        // принимаем, чтобы legacy-запись не была «missing occurredAt».
        if (node.isNumber()) {
            double seconds = node.asDouble();
            long sec = (long) seconds;
            long nanos = Math.round((seconds - sec) * 1_000_000_000d);
            return Instant.ofEpochSecond(sec, nanos);
        }
        String s = nonBlank(textOrNull(node));
        if (s == null) {
            return null;
        }
        try {
            return Instant.parse(s);
        } catch (DateTimeParseException e) {
            return null;
        }
    }
}
