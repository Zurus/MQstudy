package com.example.mq.analytics.streams;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serializer;

/**
 * ЗАГЛУШКА (ветка learn, P5c): JSON Serde для Streams вырезан —
 * вернётся в задаче 36.
 *
 * <p>Эталон (тег reference/v1.0):
 * <pre>git show reference/v1.0:analytics-service/src/main/java/com/example/mq/analytics/streams/JsonSerde.java</pre>
 *
 * <p>Было в эталоне: Serde на ObjectMapper (key/value) для
 * outgoing-топиков с JSON-значениями (ProductStats, BigDecimal)
 * и чтение сырых байтов queryable store'ов.
 *
 * <p>Заглушка сохраняет публичный API; фабрика и serde'ы —
 * UnsupportedOperationException («задача 36»).
 */
public final class JsonSerde<T> implements Serde<T> {

    private JsonSerde(Class<T> type, ObjectMapper mapper) {
        // заглушка: задача 36 — JsonSerializer/JsonDeserializer на ObjectMapper
    }

    /** Фабрика: serde типа {@code type} на mapper'е. */
    public static <T> JsonSerde<T> of(Class<T> type, ObjectMapper mapper) {
        throw new UnsupportedOperationException(
                "задача 36: JSON Serde (" + type.getSimpleName() + " на ObjectMapper)");
    }

    @Override
    public Serializer<T> serializer() {
        throw new UnsupportedOperationException(
                "задача 36: JSON serializer (ObjectMapper.writeValueAsBytes)");
    }

    @Override
    public Deserializer<T> deserializer() {
        throw new UnsupportedOperationException(
                "задача 36: JSON deserializer (ObjectMapper.readValue)");
    }
}
