package com.example.mq.common.contract;

import com.fasterxml.jackson.databind.JsonNode;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;

/**
 * ЗАГЛУШКА (ветка learn, P5b): управление версиями схем событий вырезано —
 * вернётся в задаче 22 (локальный аналог Confluent Schema Registry).
 *
 * <p>Эталон (тег reference/v1.0):
 * <pre>git show reference/v1.0:common/src/main/java/com/example/mq/common/contract/EventSchemaRegistry.java</pre>
 *
 * <p>Было в эталоне: загрузка JSON-схем (draft-07) из
 * {@code contract/schemas/<EventType>-v<версия>.json} в
 * {@link #defaultRegistry()}; producer-side валидация payload'а по схеме
 * ЕГО (типа, версии) ({@link #validatePayload} — networknt JsonSchema);
 * backward-совместимость как в Schema Registry
 * ({@link #checkBackwardCompatible} — тип/обязательные поля/enum,
 * {@link #registerSchema} — «приёмка» новой версии с отклонением
 * несовместимого изменения {@link IncompatibleSchemaException}).
 *
 * <p>Заглушка: реестр ПУСТОЙ (схемы не загружаются),
 * {@link #validatePayload} — no-op (пустой список нарушений — как
 * «для этой версии схемы нет»), совместимость/регистрация —
 * UnsupportedOperationException. Контракт, который ОСТАЁТСЯ (этапы 8D/12):
 * конверт {@code EventEnvelope} + {@code EventEnvelopeCodec} +
 * {@code EventContracts} + ресурсы contract/schemas (файлы схем —
 * часть задания 22, не решения).
 */
public class EventSchemaRegistry {

    /** Схема по ключу «EventType-vN» (JsonNode — для compatibility-анализа). */
    private final Map<String, JsonNode> schemas = new ConcurrentHashMap<>();

    /** Тестовый конструктор: свои схемы (ключи «EventType-vN»). */
    public EventSchemaRegistry(Map<String, JsonNode> schemas) {
        this.schemas.putAll(schemas);
    }

    /**
     * Реестр «со ВСЕМИ схемами из classpath».
     *
     * <p>Заглушка: classpath не читается — возвращается ПУСТОЙ реестр
     * (задача 22: загрузка contract/schemas/*.json). Для пустого реестра
     * {@link #validatePayload} ничего не валидирует — публикация и чтение
     * событий без schema-контроля продолжаются работать.
     */
    public static EventSchemaRegistry defaultRegistry() {
        // заглушка: задача 22 — загрузка JSON-схем из contract/schemas/*.json
        return new EventSchemaRegistry(Map.of());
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
     * Схема (JsonNode) для (тип, версии) — для инспекции/совместимости.
     * Возвращается КОПИЯ (defensive).
     */
    public Optional<JsonNode> schemaFor(String eventType, int version) {
        JsonNode node = schemas.get(key(eventType, version));
        return Optional.ofNullable(node == null ? null : node.deepCopy());
    }

    // ============================ ВАЛИДАЦИЯ ============================

    /**
     * Валидация payload'а события по JSON Schema ЕГО (типа, версии).
     *
     * <p>Заглушка: JSON-Schema-валидация вырезана (задача 22) — всегда
     * «нарушений нет» (как в эталоне для версий без схемы).
     *
     * @return список нарушений (пусто = валиден)
     */
    public List<String> validatePayload(String eventType, int version, JsonNode payload) {
        // заглушка: задача 22 — валидация networknt JsonSchema
        // (несовместимое тело -> DLT SCHEMA_VIOLATION делает KafkaConsumerPipeline)
        return List.of();
    }

    // ============================ СОВМЕСТИМОСТЬ ============================

    /**
     * Проверка «предложенной» схемы новой версии против схемы старой
     * (аналог testCompatibility в Schema Registry).
     *
     * @throws IllegalArgumentException если схемы старой версии нет
     */
    public CompatibilityReport checkBackwardCompatible(String eventType, int oldVersion,
                                                       JsonNode proposedNew) {
        throw new UnsupportedOperationException(
                "задача 22: проверка backward-совместимости схем "
                        + "(типы/обязательные поля/enum)");
    }

    /**
     * «Приёмка» новой версии схемы (аналог register в Schema Registry):
     * несовместимое изменение отклоняется
     * ({@link IncompatibleSchemaException}), схема не регистрируется.
     *
     * @throws IllegalArgumentException если версии нет у типа или схема
     *                                  уже зарегистрирована
     */
    public synchronized void registerSchema(String eventType, int version, JsonNode schema) {
        throw new UnsupportedOperationException(
                "задача 22: регистрация новой версии схемы с проверкой совместимости");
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
}
