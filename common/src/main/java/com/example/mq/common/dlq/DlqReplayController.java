package com.example.mq.common.dlq;

import java.util.List;
import java.util.Map;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * ЗАГЛУШКА (ветка learn, P4): REST-инспекция/replay DLT вырезана —
 * вернётся в задаче 28 (бён создаёт {@link KafkaDlqConfig}: список
 * {@code DlqReplayer} сервисов + {@link DlqMetrics}).
 *
 * <p>Эталон (тег reference/v1.0):
 * <pre>git show reference/v1.0:common/src/main/java/com/example/mq/common/dlq/DlqReplayController.java</pre>
 *
 * <p>API эталона: GET /internal/dlq/{dltTopic} (содержимое DLT, превью
 * до 300 символов), POST /internal/dlq/{dltTopic}/replay (точечный выбор
 * eventIds или все, до {@value DlqReplayer#MAX_BATCH}), GET /internal/dlq/metrics
 * (mq.dlq.* / mq.replay.*). Заглушка держит аннотации и DTO, чтобы
 * контракт маршрутов был виден; бён пока не создаётся (см. KafkaDlqConfig).
 */
@RestController
@RequestMapping("/internal/dlq")
public class DlqReplayController {

    public DlqReplayController(List<DlqReplayer> replayers, DlqMetrics metrics) {
        // заглушка: бёны пока не создаются
    }

    /** Содержимое DLT. */
    @GetMapping("/{dltTopic}")
    public ResponseEntity<DlqListResponse> list(@PathVariable String dltTopic) {
        throw new UnsupportedOperationException(
                "задача 28: GET /internal/dlq/{dltTopic} — содержимое DLT");
    }

    /**
     * Replay. Body: {@code {"eventIds": [...]}} — точечный выбор;
     * отсутствие body или пустой список — все записи DLT (до 200).
     */
    @PostMapping("/{dltTopic}/replay")
    public ResponseEntity<ReplayView> replay(@PathVariable String dltTopic,
                                             @RequestBody(required = false) ReplayRequest body) {
        throw new UnsupportedOperationException(
                "задача 28: POST /internal/dlq/{dltTopic}/replay — повторная публикация в исходный топик");
    }

    /** Сводка метрик DLQ/replay (см. DlqMetrics). */
    @GetMapping("/metrics")
    public Map<String, Object> metrics() {
        throw new UnsupportedOperationException(
                "задача 28: GET /internal/dlq/metrics — сводка mq.dlq.* / mq.replay.*");
    }

    // ============================ DTO ============================

    /** Ответ GET /internal/dlq/{dltTopic}. */
    public record DlqListResponse(String dltTopic, long size, List<DlqView> records) {
    }

    /** Одна запись DLT (value — превью до 300 символов). */
    public record DlqView(String eventId, String eventType, String key, String reason,
                          String reasonCode, String sourceTopic, long timestamp,
                          String valuePreview, boolean replayed) {
    }

    /** Тело POST /internal/dlq/{dltTopic}/replay. */
    public record ReplayRequest(List<String> eventIds) {
    }

    /** Ответ POST /internal/dlq/{dltTopic}/replay. */
    public record ReplayView(int requested, int republished,
                             List<String> failed, List<DlqView> records) {
    }
}
