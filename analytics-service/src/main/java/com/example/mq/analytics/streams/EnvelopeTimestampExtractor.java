package com.example.mq.analytics.streams;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.streams.processor.TimestampExtractor;

/**
 * ЗАГЛУШКА (ветка learn, P5c): event-time экстрактор вырезан —
 * вернётся в задаче 37 (event-time из конверта, occurredAt).
 *
 * <p>Эталон (тег reference/v1.0):
 * <pre>git show reference/v1.0:analytics-service/src/main/java/com/example/mq/analytics/streams/EnvelopeTimestampExtractor.java</pre>
 *
 * <p>Было в эталоне: timestamp записи = {@code occurredAt} из конверта
 * (EventEnvelope) — time-stream processing: watermark и окна идут по
 * ВРЕМЕНИ СОБЫТИЯ, а не по времени записи в топик; битое/отсутствующее
 * время → fallback на метку партиции (-1 → current).
 *
 * <p>Заглушка сохраняет публичный API;
 * {@link #extract} — UnsupportedOperationException («задача 37»).
 */
public class EnvelopeTimestampExtractor implements TimestampExtractor {

    private final ObjectMapper mapper;

    public EnvelopeTimestampExtractor(ObjectMapper mapper) {
        this.mapper = mapper;
    }

    @Override
    public long extract(ConsumerRecord<Object, Object> record, long partitionTimestamp) {
        // заглушка: задача 37 — occurredAt из конверта (JSON),
        // fallback на partitionTimestamp
        throw new UnsupportedOperationException(
                "задача 37: event-time экстрактор (occurredAt из EventEnvelope)");
    }
}
