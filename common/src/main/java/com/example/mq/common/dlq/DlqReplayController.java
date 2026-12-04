package com.example.mq.common.dlq;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Этап 8C: инспекция и безопасный replay DLT (REST, только Kafka-режим —
 * бён создаётся KafkaDlqConfig). {@code {dltTopic}} — имя DLT-топика
 * (например {@code orders.events.dlt}); каждый сервис знает свои DLT-топики.
 *
 * <ul>
 *   <li>{@code GET /internal/dlq/{dltTopic}} — содержимое DLT (до 200,
 *       новые сначала) + размер (mq.dlq.size);</li>
 *   <li>{@code POST /internal/dlq/{dltTopic}/replay} — body
 *       {@code {"eventIds": ["..."]}} (пустой/отсутствующий body — все
 *       записи DLT). Перепубликует в исходный топик с исходным key/eventId/
 *       заголовками; дублей не создаёт (идемпотентность consumer'ов по
 *       eventId, этапы 6/8B);</li>
 *   <li>{@code GET /internal/dlq/metrics} — сводка метрик: dlq size,
 *       dlq events по причинам, error rate, replay, reprocessed (DUPLICATE),
 *       dropped.</li>
 * </ul>
 */
@RestController
@RequestMapping("/internal/dlq")
public class DlqReplayController {

    private final Map<String, DlqReplayer> byTopic;
    private final DlqMetrics metrics;

    public DlqReplayController(List<DlqReplayer> replayers, DlqMetrics metrics) {
        this.byTopic = new HashMap<>();
        for (DlqReplayer r : replayers) {
            byTopic.put(r.dltTopic(), r);
        }
        this.metrics = metrics;
    }

    /** Содержимое DLT. */
    @GetMapping("/{dltTopic}")
    public ResponseEntity<DlqListResponse> list(@PathVariable String dltTopic) {
        DlqReplayer replayer = byTopic.get(dltTopic);
        if (replayer == null) {
            return ResponseEntity.notFound().build();
        }
        List<DlqRecord> records = replayer.list();
        List<DlqView> views = new ArrayList<>(records.size());
        for (DlqRecord r : records) {
            views.add(toView(r));
        }
        return ResponseEntity.ok(new DlqListResponse(dltTopic, replayer.size(), views));
    }

    /**
     * Replay. Body: {@code {"eventIds": [...]}} — точечный выбор;
     * отсутствие body или пустой список — все записи DLT (до 200).
     */
    @PostMapping("/{dltTopic}/replay")
    public ResponseEntity<ReplayView> replay(@PathVariable String dltTopic,
                                             @RequestBody(required = false) ReplayRequest body) {
        DlqReplayer replayer = byTopic.get(dltTopic);
        if (replayer == null) {
            return ResponseEntity.notFound().build();
        }
        List<String> ids = body == null ? null : body.eventIds();
        ReplayResult result = replayer.replay(ids);
        List<DlqView> views = new ArrayList<>(result.records().size());
        for (DlqRecord r : result.records()) {
            views.add(toView(r));
        }
        return ResponseEntity.ok(new ReplayView(result.requested(), result.republished(),
                result.failed(), views));
    }

    /** Сводка метрик DLQ/replay (см. DlqMetrics). */
    @GetMapping("/metrics")
    public Map<String, Object> metrics() {
        Map<String, Object> dlq = new LinkedHashMap<>();
        for (String topic : byTopic.keySet()) {
            Map<String, Object> t = new LinkedHashMap<>();
            Long size = metrics.dlqSize(topic);
            t.put("size", size);
            t.put("events", metrics.dlqEvents(topic));
            t.put("dropped", metrics.dropped(topic));
            String source = topic.endsWith(".dlt")
                    ? topic.substring(0, topic.length() - ".dlt".length())
                    : topic;
            BigDecimal rate = metrics.errorRate(source);
            t.put("errorRate", rate);
            t.put("reprocessed", metrics.processedCount(source, DlqMetrics.Outcome.DUPLICATE));
            dlq.put(topic, t);
        }
        Map<String, Object> root = new LinkedHashMap<>();
        root.put("dlq", dlq);
        root.put("replay", Map.of(
                "operations", metrics.replayOperations(),
                "messages", metrics.replayMessages()));
        return root;
    }

    // ============================ DTO ============================

    private static DlqView toView(DlqRecord r) {
        String value = r.value();
        String preview = value == null ? null
                : (value.length() > 300 ? value.substring(0, 300) + "..." : value);
        return new DlqView(r.eventId(), r.eventType(), r.key(), r.reason(), r.reasonCode(),
                r.sourceTopic(), r.timestamp(), preview, r.replayed());
    }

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
