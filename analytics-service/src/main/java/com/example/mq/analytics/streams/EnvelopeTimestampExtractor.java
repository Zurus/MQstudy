package com.example.mq.analytics.streams;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.streams.processor.TimestampExtractor;

import java.time.Instant;
import java.time.format.DateTimeParseException;

/**
 * Event-time для потока: время события берём из {@code occurredAt}
 * конверта (а не из метки записи в Kafka — createTime).
 *
 * <p>Зачем:
 * <ul>
 *   <li>оконные агрегаты и watermark строятся по ВРЕМЕНИ СОБЫТИЯ — иначе
 *       статистика «переезжала бы» между окнами при redelivery/replay;</li>
 *   <li>late-проверка (lookup-join с watermark) работает на event time;</li>
 *   <li>e2e-latency = «сейчас» - occurredAt меряется корректно.</li>
 * </ul>
 *
 * <p>Если occurredAt нет/битый — возвращаем {@code partitionTimestamp}
 * (для stream-источника это -1), и Streams использует метку самой записи.
 */
public class EnvelopeTimestampExtractor implements TimestampExtractor {

    private final ObjectMapper mapper;

    public EnvelopeTimestampExtractor(ObjectMapper mapper) {
        this.mapper = mapper;
    }

    @Override
    public long extract(ConsumerRecord<Object, Object> record, long partitionTimestamp) {
        Object value = record.value();
        if (value instanceof byte[] bytes && bytes.length > 0) {
            try {
                JsonNode root = mapper.readTree(bytes);
                String occurredAt = root.path("occurredAt").asText(null);
                if (occurredAt == null) {
                    occurredAt = root.path("payload").path("occurredAt").asText(null);
                }
                if (occurredAt != null) {
                    try {
                        return Instant.parse(occurredAt).toEpochMilli();
                    } catch (DateTimeParseException ignore) {
                        // битое время -> fallback на метку записи
                    }
                }
            } catch (Exception ignore) {
                // не JSON -> fallback на метку записи
            }
        }
        return partitionTimestamp >= 0 ? partitionTimestamp : -1L;
    }
}
