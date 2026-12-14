package com.example.mq.common.dlq;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.util.Collection;
import java.util.List;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.kafka.core.KafkaTemplate;

/**
 * ЗАГЛУШКА (ветка learn, P4): инспекция/replay DLT (Kafka) вырезаны —
 * вернутся в задаче 28 (replayer + REST из common, см. {@link KafkaDlqConfig}).
 *
 * <p>Эталон (тег reference/v1.0):
 * <pre>git show reference/v1.0:common/src/main/java/com/example/mq/common/dlq/DlqReplayer.java</pre>
 *
 * <p>Было в эталоне: reader-only consumer DLT (list до {@value #MAX_BATCH}
 * записей), AdminClient для size(), replay через KafkaTemplate
 * (producer send + confirm по таймауту), метрики mq.dlq.* / mq.replay.*,
 * gauge mq.dlq.size на scrape.
 *
 * <p>Заглушка НЕ создаёт Kafka-клиенты в конструкторе (эталон создавал
 * AdminClient) — bean'ы replayer в сервисах пока вырезаны, любой вызов
 * публичного API бросает UnsupportedOperationException.
 */
public class DlqReplayer implements AutoCloseable {

    public static final int MAX_BATCH = 200;

    private final String dltTopic;

    public DlqReplayer(String bootstrapServers,
                       String dltTopic,
                       KafkaTemplate<String, String> producer,
                       DlqMetrics metrics,
                       ObjectMapper json,
                       Duration confirmTimeout) {
        this.dltTopic = dltTopic;
    }

    /** Все записи DLT (до MAX_BATCH, новые — сначала). */
    public List<DlqRecord> list() {
        return list(MAX_BATCH);
    }

    /** Записи DLT, не больше limit. */
    public List<DlqRecord> list(int limit) {
        throw new UnsupportedOperationException(
                "задача 28: чтение DLT (reader-only consumer, до " + MAX_BATCH + " записей)");
    }

    /** Размер DLT (log-end - log-start); > MAX_BATCH — приближённо (только конец). */
    public long size() {
        throw new UnsupportedOperationException(
                "задача 28: размер DLT (AdminClient, endOffsets - beginningOffsets)");
    }

    /**
     * Повторная публикация выбранных записей в исходный топик (key/offset —
     * те же; eventId/idempotency-маркеры consumer'ов защищают от дублей).
     */
    public ReplayResult replay(Collection<String> eventIds) {
        throw new UnsupportedOperationException(
                "задача 28: replay DLT в исходный топик (KafkaTemplate + confirm)");
    }

    /** Тема DLT этого replayer'а (ключ в REST /internal/dlq/{dltTopic}). */
    public String dltTopic() {
        return dltTopic;
    }

    @Override
    public void close() {
        // заглушка: клиентов нет, закрывать нечего
    }
}
