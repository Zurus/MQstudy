package com.example.mq.common.contract;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.networknt.schema.JsonSchema;
import com.networknt.schema.JsonSchemaFactory;
import com.networknt.schema.SpecVersion;
import com.networknt.schema.ValidationMessage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.io.Resource;
import org.springframework.core.io.support.PathMatchingResourcePatternResolver;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Локальный аналог Confluent Schema Registry (этап 12: управление
 * контрактами событий).
 *
 * <p>Схемы (JSON Schema, draft-07) лежат в
 * {@code common/src/main/resources/contract/schemas} как
 * {@code <EventType>-v<версия>.json} и загружаются в класс при старте
 * ({@link #defaultRegistry()}). Каждой паре (eventType, eventVersion)
 * соответствует ИММУТАБЕЛЬНАЯ схема: старым версиям — старые схемы, новым
 * — новые. Consumer валидирует payload по схеме ЕГО версии
 * ({@link #validatePayload}) — это и есть «consumer читает и текущую, и
 * предыдущие версии», а несовместимое тело (смена типа, потеря
 * обязательного поля, значение вне enum) уходит в DLT (SCHEMA_VIOLATION)
 * без retry.
 *
 * <p>Backward-совместимость проверяется явно, как в реальном Schema
 * Registry (аналог {@code testCompatibility}): {@link #checkBackwardCompatible}
 * сравнивает старую и новую схемы по правилам эволюции (см. README,
 * «Этап 12»). {@link #registerSchema} — «приёмка» новой версии:
 * несовместимое изменение ОТКЛОНЯЕТСЯ ({@link IncompatibleSchemaException})
 * — схема не становится частью контракта, producer её не использует.
 *
 * <p>Почему JSON Schema, а не Avro / полный Schema Registry — в README
 * («JSON Schema vs Avro», «Когда нужен Schema Registry»).
 */
public class EventSchemaRegistry {

    private static final Logger log = LoggerFactory.getLogger(EventSchemaRegistry.class);

    /** Схема по ключу «EventType-vN» (JsonNode — для compatibility-анализа). */
    private final Map<String, JsonNode> schemas = new ConcurrentHashMap<>();
    /** Компилированные схемы (кэш): ключ -> JsonSchema (networknt). */
    private final Map<String, JsonSchema> compiled = new ConcurrentHashMap<>();
    private final JsonSchemaFactory factory =
            JsonSchemaFactory.getInstance(SpecVersion.VersionFlag.V7);

    /** Тестовый конструктор: свои схемы (ключи «EventType-vN»). */
    public EventSchemaRegistry(Map<String, JsonNode> schemas) {
        this.schemas.putAll(schemas);
    }

    /**
     * Реестр со ВСЕМИ схемами из classpath (contract/schemas/*.json).
     * Используются и сервисами (KafkaConsumerPipeline, EventEnvelopeCodec),
     * и unit-тестами.
     */
    public static EventSchemaRegistry defaultRegistry() {
        EventSchemaRegistry registry = new EventSchemaRegistry(Map.of());
        ObjectMapper mapper = new ObjectMapper();
        try {
            Resource[] resources = new PathMatchingResourcePatternResolver()
                    .getResources("classpath*:contract/schemas/*.json");
            for (Resource r : resources) {
                String name = r.getFilename();
                if (name == null) {
                    continue;
                }
                String key = name.endsWith(".json")
                        ? name.substring(0, name.length() - ".json".length())
                        : name;
                registry.schemas.put(key, mapper.readTree(r.getInputStream()));
            }
        } catch (IOException e) {
            throw new IllegalStateException(
                    "Cannot load event JSON schemas from classpath:contract/schemas", e);
        }
        log.info("EventSchemaRegistry: loaded {} event schemas: {}",
                registry.schemas.size(), registry.schemas.keySet());
        return registry;
    }

    // ============================ ПОИСК ============================

    /** Есть ли схема для (тип, версии)? */
    public boolean hasSchema(String eventType, int version) {
        return schemas.containsKey(key(eventType, version));
    }

    /** Самая большая версия типа (empty, если схем нет). */
    public OptionalInt latestVersion(String eventType) {
        return versions(eventType).stream().mapToInt(Integer::intValue).max();
    }

    /** Все версии типа, для которых есть схема (отсортированы). */
    public Set<Integer> versions(String eventType) {
        Set<Integer> out = new TreeSet<>();
        for (String k : schemas.keySet()) {
            if (typeOfKey(k).equals(eventType)) {
                out.add(versionOfKey(k));
            }
        }
        return Collections.unmodifiableSet(out);
    }

    /**
     * Схема (JsonNode) для (тип, версия) — для инспекции/совместимости.
     * Возвращается КОПИЯ (defensive): изменение возвращённого узла не
     * затрагивает схему в реестре (реестр — источник правды).
     */
    public Optional<JsonNode> schemaFor(String eventType, int version) {
        JsonNode node = schemas.get(key(eventType, version));
        return Optional.ofNullable(node == null ? null : node.deepCopy());
    }

    // ============================ ВАЛИДАЦИЯ ============================

    /**
     * Валидация payload'а события по JSON Schema ЕГО (типа, версии).
     *
     * @return список нарушений (пусто = валиден). Если для (типа, версии)
     *         схемы НЕТ — валидация пропускается (возвращается пустой
     *         список): не каждое событие ещё «под управлением» схемой.
     */
    public List<String> validatePayload(String eventType, int version, JsonNode payload) {
        JsonNode schemaNode = schemas.get(key(eventType, version));
        if (schemaNode == null || payload == null) {
            return List.of();
        }
        JsonSchema schema = compiled.computeIfAbsent(
                key(eventType, version), x -> factory.getSchema(schemaNode.toString()));
        List<String> violations = new ArrayList<>();
        for (ValidationMessage m : schema.validate(normalize(payload))) {
            violations.add(m.getMessage());
        }
        return violations;
    }

    /**
     * Нормализация: явный {@code null} в опциональном поле == «поля нет»
     * (legacy-сообщения этапов 8D-11 сериализовали null'ы явно, а новые
     * producer'ы их опускают — для схемы это одно и то же).
     */
    private static JsonNode normalize(JsonNode payload) {
        if (!payload.isObject()) {
            return payload;
        }
        com.fasterxml.jackson.databind.node.ObjectNode copy = payload.deepCopy();
        copy.fields().forEachRemaining(
                entry -> { if (entry.getValue().isNull()) { copy.remove(entry.getKey()); } });
        return copy;
    }

    // ============================ СОВМЕСТИМОСТЬ ============================

    /**
     * Проверка «предложенной» схемы новой версии против схемы старой
     * (аналог testCompatibility в Schema Registry). Правила (см. README):
     * <ul>
     *   <li>TYPE_CHANGED — смена типа поля — BREAKING (старый consumer
     *       упадёт на разборе: строка «100.00» не превратится в
     *       BigDecimal, и наоборот — молчаливое искажение);</li>
     *   <li>FIELD_REMOVED — удаление поля — BREAKING (старый consumer
     *       ожидает его: там, где раньше было значение, теперь null);</li>
     *   <li>REQUIRED_ADDED — новое/опциональное поле стало обязательным —
     *       BREAKING (старые сообщения этого поля не содержат);</li>
     *   <li>ENUM_VALUE_REMOVED — убрано значение enum — BREAKING (старые
     *       сообщения не пройдут новую валидацию);</li>
     *   <li>CONSTRAINT_TIGHTENED — free-form стал enum — BREAKING (старые
     *       значения не пройдут новую валидацию);</li>
     *   <li>OPTIONAL_ADDED — новое опциональное поле — OK (старый consumer
     *       игнорирует неизвестные поля);</li>
     *   <li>ENUM_VALUE_ADDED — новое значение enum — OK (consumer читает
     *       поле как String и реагирует генерично; строгий switch по
     *       значению запрещён политикой проекта).</li>
     * </ul>
     *
     * @throws IllegalArgumentException если схемы старой версии нет
     */
    public CompatibilityReport checkBackwardCompatible(String eventType, int oldVersion,
                                                       JsonNode proposedNew) {
        String oldKey = key(eventType, oldVersion);
        JsonNode oldSchema = schemas.get(oldKey);
        if (oldSchema == null) {
            throw new IllegalArgumentException("No schema for " + eventType + " v" + oldVersion);
        }
        List<CompatibilityChange> changes = new ArrayList<>();
        JsonNode oldProps = oldSchema.path("properties");
        JsonNode newProps = proposedNew.path("properties");
        List<String> oldRequired = stringList(oldSchema.path("required"));
        List<String> newRequired = stringList(proposedNew.path("required"));

        // 1) Поля, которые были в СТАРОЙ схеме
        for (String field : fieldNames(oldProps)) {
            JsonNode oldField = oldProps.get(field);
            JsonNode newField = newProps.path(field);
            if (newField.isMissingNode()) {
                changes.add(new CompatibilityChange(CompatibilityChange.FIELD_REMOVED, field,
                        true,
                        "field '" + field + "' removed — old consumers may read it"));
                continue;
            }
            String oldType = typeOf(oldField);
            String newType = typeOf(newField);
            if (!oldType.equals(newType)) {
                changes.add(new CompatibilityChange(CompatibilityChange.TYPE_CHANGED, field,
                        true,
                        "field '" + field + "': type changed from '" + oldType
                                + "' to '" + newType + "'"));
            }
            List<String> oldEnum = stringList(oldField.path("enum"));
            List<String> newEnum = stringList(newField.path("enum"));
            if (!oldEnum.isEmpty() && !newEnum.isEmpty()) {
                if (!newEnum.containsAll(oldEnum)) {
                    List<String> removed = new ArrayList<>(oldEnum);
                    removed.removeAll(newEnum);
                    changes.add(new CompatibilityChange(CompatibilityChange.ENUM_VALUE_REMOVED,
                            field, true,
                            "enum values removed from '" + field + "': " + removed));
                } else if (!newEnum.equals(oldEnum)) {
                    List<String> added = new ArrayList<>(newEnum);
                    added.removeAll(oldEnum);
                    changes.add(new CompatibilityChange(CompatibilityChange.ENUM_VALUE_ADDED,
                            field, false,
                            "new enum values for '" + field + "': " + added
                                    + " (consumers must treat values generically)"));
                }
            } else if (oldEnum.isEmpty() && !newEnum.isEmpty()) {
                changes.add(new CompatibilityChange(CompatibilityChange.CONSTRAINT_TIGHTENED,
                        field, true,
                        "field '" + field + "' became enum-restricted — old free-form "
                                + "values would fail validation"));
            }
            if (!oldRequired.contains(field) && newRequired.contains(field)) {
                changes.add(new CompatibilityChange(CompatibilityChange.REQUIRED_ADDED, field,
                        true,
                        "field '" + field + "' became required — old messages do not "
                                + "contain it"));
            }
        }
        // 2) Новые поля (были только в новой схеме)
        for (String field : fieldNames(newProps)) {
            if (oldProps.path(field).isMissingNode()) {
                if (newRequired.contains(field)) {
                    changes.add(new CompatibilityChange(CompatibilityChange.REQUIRED_ADDED,
                            field, true,
                            "new field '" + field + "' is required — old messages do not "
                                    + "contain it"));
                } else {
                    changes.add(new CompatibilityChange(CompatibilityChange.OPTIONAL_ADDED,
                            field, false,
                            "new optional field '" + field + "' — old consumers ignore "
                                    + "unknown fields"));
                }
            }
        }
        return new CompatibilityReport(changes);
    }

    /**
     * «Приёмка» новой версии схемы (аналог register в Schema Registry).
     * Новая версия сравнивается с ближайшей предыдущей: несовместимое
     * изменение ОТКЛОНЯЕТСЯ ({@link IncompatibleSchemaException} с полным
     * отчётом) и схема НЕ регистрируется — producer её не опубликует.
     * Совместное изменение регистрируется и становится частью контракта.
     *
     * @throws IllegalArgumentException если версии нет у типа или схема
     *                                  уже зарегистрирована
     */
    public synchronized void registerSchema(String eventType, int version, JsonNode schema) {
        String k = key(eventType, version);
        if (schemas.containsKey(k)) {
            throw new IllegalStateException("Schema already registered: " + k);
        }
        int previous = -1;
        for (int v : versions(eventType)) {
            if (v < version && v > previous) {
                previous = v;
            }
        }
        if (previous >= 0) {
            CompatibilityReport report = checkBackwardCompatible(eventType, previous, schema);
            if (!report.isCompatible()) {
                throw new IncompatibleSchemaException(eventType, version, previous, report);
            }
        }
        schemas.put(k, schema.deepCopy());
        log.info("Schema ACCEPTED: {} (previous: {})", k, previous >= 0 ? "v" + previous : "none");
    }

    // ============================ ХЕЛПЕРЫ КЛЮЧЕЙ ============================

    static String key(String eventType, int version) {
        return eventType + "-v" + version;
    }

    static String typeOfKey(String key) {
        int idx = key.lastIndexOf("-v");
        return idx > 0 ? key.substring(0, idx) : key;
    }

    static int versionOfKey(String key) {
        int idx = key.lastIndexOf("-v");
        return Integer.parseInt(key.substring(idx + 2));
    }

    private static List<String> stringList(JsonNode node) {
        List<String> out = new ArrayList<>();
        if (node != null && node.isArray()) {
            for (JsonNode e : node) {
                if (e.isValueNode()) {
                    out.add(e.asText());
                }
            }
        }
        return out;
    }

    private static List<String> fieldNames(JsonNode props) {
        List<String> out = new ArrayList<>();
        if (props != null && props.isObject()) {
            props.fieldNames().forEachRemaining(out::add);
        }
        return out;
    }

    private static String typeOf(JsonNode field) {
        JsonNode t = field.path("type");
        return t.isMissingNode() ? "" : t.asText();
    }
}
