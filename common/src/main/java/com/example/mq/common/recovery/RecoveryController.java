package com.example.mq.common.recovery;

import com.example.mq.common.dlq.DlqMetrics;
import com.example.mq.common.metrics.RecoveryMetrics;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.core.env.Environment;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Этап 8F (recovery): единая точка «что с восстановлением» (REST, Kafka-режим —
 * бён создаёт KafkaDlqConfig).
 *
 * <p>{@code GET /internal/recovery} — сводка для оператора (и для runbook):
 * <pre>
 * {
 *   "service": "order-service",
 *   "startedAt": "2025-01-01T10:00:00Z",   // когда стартовал процесс
 *   "uptimeSeconds": 42,                    // сколько работает СЕЙЧАС
 *   "dlq": { "orders.events.dlt": 0, ... }, // сколько записей в каждом DLT
 *   "components": {                         // расширения сервиса (RecoveryStatusProvider)
 *     "outbox": { "pending": 0, "failed": 0, ... }
 *   }
 * }
 * </pre>
 *
 * <p>Это НЕ замена метрикам (lag/dlq.size/outbox.* в actuator'е) — это
 * человекочитаемая сводка «здоров ли процесс, где копятся события, что
 * требует внимания», которой хватает для первых шагов runbook'а.
 *
 * <p>Устойчивость к сбоям: DlqMetrics-размеры и статусы компонентов
 * вычисляются лениво и не бросают исключений наружу (см.
 * {@link RecoveryStatusProvider}).
 */
@RestController
@RequestMapping("/internal/recovery")
public class RecoveryController {

    private final RecoveryMetrics recovery;
    private final ObjectProvider<DlqMetrics> dlqMetrics;
    private final List<RecoveryStatusProvider> providers;
    private final Environment environment;

    public RecoveryController(RecoveryMetrics recovery,
                              ObjectProvider<DlqMetrics> dlqMetrics,
                              List<RecoveryStatusProvider> providers,
                              Environment environment) {
        this.recovery = recovery;
        this.dlqMetrics = dlqMetrics;
        this.providers = providers == null ? List.of() : providers;
        this.environment = environment;
    }

    @GetMapping
    public Map<String, Object> summary() {
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("service", environment.getProperty("spring.application.name", "unknown"));
        out.put("startedAt", recovery.startedAt().toString());
        out.put("uptimeSeconds", recovery.uptimeSeconds());

        DlqMetrics dlq = dlqMetrics.getIfAvailable();
        if (dlq != null) {
            Map<String, Long> sizes = dlq.dlqSizes();
            Map<String, Long> ordered = new LinkedHashMap<>();
            sizes.entrySet().stream()
                    .sorted(Comparator.comparing(Map.Entry::getKey))
                    .forEach(e -> ordered.put(e.getKey(), e.getValue()));
            out.put("dlq", ordered);
        }

        if (!providers.isEmpty()) {
            Map<String, Object> components = new LinkedHashMap<>();
            List<String> names = new ArrayList<>();
            for (RecoveryStatusProvider p : providers) {
                names.add(p.name());
            }
            names.sort(Comparator.naturalOrder());
            for (String name : names) {
                for (RecoveryStatusProvider p : providers) {
                    if (p.name().equals(name)) {
                        components.put(name, p.status());
                        break;
                    }
                }
            }
            out.put("components", components);
        }
        return out;
    }
}
