package com.example.mq.order.api;

import com.example.mq.order.outbox.OutboxEntry;
import com.example.mq.order.outbox.OutboxReplayer;
import com.example.mq.order.outbox.OutboxReplayResult;
import com.example.mq.order.outbox.OutboxRecoveryStatus;
import com.example.mq.order.persistence.OutboxEntryRepository;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.data.domain.PageRequest;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Этап 8F (recovery): инспекция и replay НЕОБРАБОТАННЫХ outbox-записей
 * (REST, только Kafka-режим; см. README «Этап 8F» и RUNBOOK-8F).
 *
 * <ul>
 *   <li>{@code GET /internal/outbox/status} — состояние outbox: pending/
 *       failed, самая старая PENDING, пауза relay, последний publish,
 *       счётчики (тот же контент, что компонент "outbox" в
 *       GET /internal/recovery);</li>
 *   <li>{@code GET /internal/outbox/records?limit=100} — необработанные
 *       записи (PENDING + FAILED, в порядке id) с превью payload —
 *       «что накопилось и почему»;</li>
 *   <li>{@code POST /internal/outbox/replay} — body
 *       {@code {"ids": [1,2], "includeFailed": true}}; ids пуст/отсутствует
 *       — ВСЕ необработанные; includeFailed — да/нет брать FAILED
 *       (защита от «всё подряд»). Идемпотентно: eventId не меняется,
 *       consumer'ы идемпотентны (этапы 6/8B), повторный replay — no-op
 *       для уже PROCESSED записей.</li>
 * </ul>
 */
@RestController
@RequestMapping("/internal/outbox")
@ConditionalOnProperty(prefix = "app.kafka", name = "enabled", havingValue = "true")
public class OutboxReplayController {

    private final OutboxReplayer replayer;
    private final OutboxEntryRepository outbox;
    private final OutboxRecoveryStatus status;

    public OutboxReplayController(OutboxReplayer replayer,
                                  OutboxEntryRepository outbox,
                                  OutboxRecoveryStatus status) {
        this.replayer = replayer;
        this.outbox = outbox;
        this.status = status;
    }

    /** Состояние outbox (сводка «где копятся события»). */
    @GetMapping("/status")
    public Map<String, Object> status() {
        return status.status();
    }

    /** Необработанные записи (PENDING + FAILED), в порядке id (хронология). */
    @GetMapping("/records")
    public List<RecordView> records(@RequestParam(name = "limit", defaultValue = "100") int limit) {
        int safeLimit = Math.max(1, Math.min(limit, 1000));
        return outbox.findUnprocessed(PageRequest.of(0, safeLimit)).stream()
                .map(OutboxReplayController::toView)
                .toList();
    }

    /**
     * Replay необработанных записей. Body: {@code {"ids":[...],
     * "includeFailed":bool}} (body/ids можно не давать — все необработанные).
     */
    @PostMapping("/replay")
    public ResponseEntity<OutboxReplayResult> replay(
            @RequestBody(required = false) ReplayRequest body) {
        OutboxReplayResult result = replayer.replay(
                body == null ? null : body.ids(),
                body != null && body.includeFailed());
        return ResponseEntity.ok(result);
    }

    // ============================ DTO ============================

    /** Тело POST /internal/outbox/replay. */
    public record ReplayRequest(List<Long> ids, boolean includeFailed) {
    }

    /** Одна необработанная запись (payload — превью до 300 символов). */
    public record RecordView(Long id, String aggregateType, UUID aggregateId,
                             String eventType, String status, int retryCount,
                             Instant createdAt, Instant nextRetryAt,
                             Instant processedAt, String payloadPreview) {
    }

    static RecordView toView(OutboxEntry e) {
        String payload = e.getPayload();
        String preview = payload == null ? null
                : (payload.length() > 300 ? payload.substring(0, 300) + "..." : payload);
        return new RecordView(e.getId(), e.getAggregateType(), e.getAggregateId(),
                e.getEventType().name(), e.getStatus().name(), e.getRetryCount(),
                e.getCreatedAt(), e.getNextRetryAt(), e.getProcessedAt(), preview);
    }
}
