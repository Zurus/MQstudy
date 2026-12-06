package com.example.mq.order.outbox;

import com.example.mq.common.metrics.OutboxMetrics;
import com.example.mq.common.recovery.RecoveryStatusProvider;
import com.example.mq.order.persistence.OutboxEntryRepository;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Этап 8F (recovery): часть сводки {@code GET /internal/recovery}
 * (компонент "outbox") — состояние outbox как места, где «живёт» событие
 * до доставки в Kafka.
 *
 * <p>Ключевые сигналы (см. RUNBOOK-8F):
 * <ul>
 *   <li>{@code pending > 0} и растёт — relay не успевает / брокер не
 *       подтверждает (или БД была мёртва);</li>
 *   <li>{@code failed > 0} — требуются операторские действия (replay с
 *       includeFailed после устранения причины, либо правка payload);</li>
 *   <li>{@code lastPublishAt} давно в прошлом (при живом потоке) — relay
 *       не публикует (брокер/БД мёртвы);</li>
 *   <li>{@code relayPaused} — учебная/аварийная пауза relay.</li>
 * </ul>
 *
 * <p>Метод не бросает исключений: БД может быть недоступна ровно в тот
 * момент, когда оператор смотрит сводку после сбоя (значения — null).
 */
@Component
@ConditionalOnProperty(prefix = "app.kafka", name = "enabled", havingValue = "true")
public class OutboxRecoveryStatus implements RecoveryStatusProvider {

    private final OutboxEntryRepository outbox;
    private final OutboxRelay relay;
    private final OutboxMetrics metrics;

    public OutboxRecoveryStatus(OutboxEntryRepository outbox, OutboxRelay relay,
                                OutboxMetrics metrics) {
        this.outbox = outbox;
        this.relay = relay;
        this.metrics = metrics;
    }

    @Override
    public String name() {
        return "outbox";
    }

    @Override
    public Map<String, Object> status() {
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("pending", safeCount(() -> outbox.countByStatus(OutboxStatus.PENDING)));
        out.put("failed", safeCount(() -> outbox.countByStatus(OutboxStatus.FAILED)));
        out.put("oldestPendingAt", safeCall(outbox::findOldestPendingCreatedAt));
        out.put("relayPaused", relay.isPaused());
        out.put("lastPublishAt", metrics.lastPublishAt() == null ? null
                : metrics.lastPublishAt().toString());
        out.put("publishFailures", metrics.publishFailures());
        out.put("replay", Map.of(
                "operations", metrics.replayOperations(),
                "records", metrics.replayRecords(),
                "failed", metrics.replayFailed()));
        return out;
    }

    private static Long safeCount(java.util.function.Supplier<Long> s) {
        try {
            return s.get();
        } catch (Exception e) {
            return null; // БД недоступна — сам факт видим в null
        }
    }

    private static Object safeCall(java.util.function.Supplier<java.time.Instant> s) {
        try {
            java.time.Instant v = s.get();
            return v == null ? null : v.toString();
        } catch (Exception e) {
            return null;
        }
    }

}
