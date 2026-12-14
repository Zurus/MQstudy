package com.example.mq.order.api;

import com.example.mq.order.outbox.OutboxReplayResult;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * ЗАГЛУШКА (ветка learn, P4): REST-инспекция/replay outbox вырезана —
 * вернётся в задаче 28 (OutboxReplayer + бён replayer в KafkaConfig +
 * OutboxRecoveryStatus).
 *
 * <p>Эталон (тег reference/v1.0):
 * <pre>git show reference/v1.0:order-service/src/main/java/com/example/mq/order/api/OutboxReplayController.java</pre>
 *
 * <p>API эталона: GET /internal/outbox/status (сводка состояния outbox),
 * GET /internal/outbox/records?limit= (PENDING + FAILED, хронология),
 * POST /internal/outbox/replay ({"ids":[...], "includeFailed":bool}).
 * Заглушка держит аннотации и DTO, бён без зависимостей, методы бросают
 * UnsupportedOperationException.
 */
@RestController
@RequestMapping("/internal/outbox")
@ConditionalOnProperty(prefix = "app.kafka", name = "enabled", havingValue = "true")
public class OutboxReplayController {

    /** Состояние outbox (сводка «где копятся события»). */
    @GetMapping("/status")
    public Map<String, Object> status() {
        throw new UnsupportedOperationException(
                "задача 28: GET /internal/outbox/status — сводка состояния outbox (OutboxRecoveryStatus)");
    }

    /** Необработанные записи (PENDING + FAILED), в порядке id (хронология). */
    @GetMapping("/records")
    public List<RecordView> records(@RequestParam(name = "limit", defaultValue = "100") int limit) {
        throw new UnsupportedOperationException(
                "задача 28: GET /internal/outbox/records — PENDING + FAILED записи outbox");
    }

    /**
     * Replay необработанных записей. Body: {@code {"ids":[...],
     * "includeFailed":bool}} (body/ids можно не давать — все необработанные).
     */
    @PostMapping("/replay")
    public ResponseEntity<OutboxReplayResult> replay(
            @RequestBody(required = false) ReplayRequest body) {
        throw new UnsupportedOperationException(
                "задача 28: POST /internal/outbox/replay — повторная отправка через OrderEventSender");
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
}
