package com.example.mq.order.outbox;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.example.mq.common.metrics.OutboxMetrics;
import com.example.mq.order.persistence.OutboxEntryRepository;
import java.util.Collection;

/**
 * ЗАГЛУШКА (ветка learn, P4): replay outbox вырезан — вернётся в задаче
 * 28 (вместе с бёном outboxReplayer в KafkaConfig и
 * {@link com.example.mq.order.api.OutboxReplayController}).
 *
 * <p>Эталон (тег reference/v1.0):
 * <pre>git show reference/v1.0:order-service/src/main/java/com/example/mq/order/outbox/OutboxReplayer.java</pre>
 *
 * <p>Было в эталоне: выборка PENDING (+ FAILED по флагу), повторная
 * отправка через {@link OrderEventSender} (те же payload/key), отметка
 * PROCESSED после подтверждения брокера, FAILED-записи — только явным
 * includeFailed, метрики mq.outbox.* (реплей отдельно от relay; гонка
 * relay/replay -> at-least-once -> идемпотентность consumer'а).
 */
public class OutboxReplayer {

    public OutboxReplayer(OutboxEntryRepository outbox,
                          OrderEventSender sender,
                          ObjectMapper objectMapper,
                          OutboxProperties properties,
                          OutboxMetrics metrics) {
        // заглушка: replay не выполняем
    }

    /**
     * Повторная отправка выбранных записей (null/пусто — все PENDING,
     * FAILED — только при includeFailed).
     */
    public OutboxReplayResult replay(Collection<Long> ids, boolean includeFailed) {
        throw new UnsupportedOperationException(
                "задача 28: replay outbox-записей через OrderEventSender (PENDING + includeFailed)");
    }
}
