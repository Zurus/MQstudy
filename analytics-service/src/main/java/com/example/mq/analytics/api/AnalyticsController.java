package com.example.mq.analytics.api;

import com.example.mq.analytics.streams.StreamsManager;
import com.example.mq.analytics.streams.StreamsMetrics;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Внутреннее API analytics-service (этап 16):
 *
 * <ul>
 *   <li>{@code GET /internal/analytics/stats} — содержимое state store
 *       (queryable stores) + размеры; так же удобно для ручной проверки
 *       «что посчиталось»;</li>
 *   <li>{@code GET /internal/analytics/metrics} — метрики: input/output
 *       rate, late, e2e latency, state store size, commit interval;</li>
 *   <li>{@code POST /internal/analytics/replay} — пересчёт статистики с нуля
 *       (offsets -> earliest + очистка stateDir + рестарт Streams).</li>
 * </ul>
 *
 * <p>Метрики дублируются в Micrometer: {@code /actuator/prometheus}
 * (имена mq.streams.*).
 */
@RestController
@RequestMapping("/internal/analytics")
public class AnalyticsController {

    private final StreamsManager manager;
    private final StreamsMetrics metrics;

    public AnalyticsController(StreamsManager manager, StreamsMetrics metrics) {
        this.manager = manager;
        this.metrics = metrics;
    }

    @GetMapping("/stats")
    public Map<String, Object> stats() {
        return manager.stateSnapshot();
    }

    @GetMapping("/metrics")
    public Map<String, Object> metrics() {
        return metrics.snapshot();
    }

    @PostMapping("/replay")
    public Map<String, Object> replay() {
        manager.replay();
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("status", "restarted");
        result.put("note", "offsets входов -> earliest, stateDir очищен, Streams пересчитывает с нуля");
        result.put("at", Instant.now().toString());
        return result;
    }
}
