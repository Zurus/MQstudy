package com.example.mq.analytics.streams;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serializer;

import java.util.Map;

/**
 * JSON Serde для value-типов state store и outgoing-топиков
 * (ProductStats, OrderWindowStat, BigDecimal и т.п.).
 *
 * <p>Минималистичный (без configure-магии): тип задаётся конструктором,
 * mapper — тот самый, что в сервисе (JavaTimeModule и пр.).
 */
public final class JsonSerde<T> implements Serde<T> {

    private final Serializer<T> serializer;
    private final Deserializer<T> deserializer;

    private JsonSerde(Class<T> type, ObjectMapper mapper) {
        this.serializer = new JsonSerializer<>(mapper);
        this.deserializer = new JsonDeserializer<>(type, mapper);
    }

    public static <T> JsonSerde<T> of(Class<T> type, ObjectMapper mapper) {
        return new JsonSerde<>(type, mapper);
    }

    @Override
    public Serializer<T> serializer() {
        return serializer;
    }

    @Override
    public Deserializer<T> deserializer() {
        return deserializer;
    }

    private static final class JsonSerializer<T> implements Serializer<T> {
        private final ObjectMapper mapper;

        private JsonSerializer(ObjectMapper mapper) {
            this.mapper = mapper;
        }

        @Override
        public void configure(Map<String, ?> configs, boolean isKey) {
        }

        @Override
        public byte[] serialize(String topic, T data) {
            if (data == null) {
                return null;
            }
            try {
                return mapper.writeValueAsBytes(data);
            } catch (JsonProcessingException e) {
                throw new SerializationException("cannot serialize " + data.getClass().getName(), e);
            }
        }

        @Override
        public void close() {
        }
    }

    private static final class JsonDeserializer<T> implements Deserializer<T> {
        private final Class<T> type;
        private final ObjectMapper mapper;

        private JsonDeserializer(Class<T> type, ObjectMapper mapper) {
            this.type = type;
            this.mapper = mapper;
        }

        @Override
        public void configure(Map<String, ?> configs, boolean isKey) {
        }

        @Override
        public T deserialize(String topic, byte[] data) {
            if (data == null) {
                return null;
            }
            try {
                return mapper.readValue(data, type);
            } catch (java.io.IOException e) {
                throw new SerializationException("cannot deserialize to " + type.getName(), e);
            }
        }

        @Override
        public void close() {
        }
    }
}
