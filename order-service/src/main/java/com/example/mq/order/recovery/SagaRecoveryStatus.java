package com.example.mq.order.recovery;

import com.example.mq.common.metrics.SagaMetrics;
import com.example.mq.common.recovery.RecoveryStatusProvider;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Этап 10 (финальный инцидент): часть сводки {@code GET /internal/recovery}
 * (компонент "saga") — состояние saga-компенсаций.
 *
 * <p>Ответ на вопрос «какие компенсации были выполнены»:
 * <ul>
 *   <li>{@code initiated} — компенсации по причинам (запущены: PAID ->
 *       CANCELLING + OrderCancelled);</li>
 *   <li>{@code completed} — компенсации по причинам (завершены:
 *       PaymentRefunded, CANCELLED);</li>
 *   <li>{@code pending} — запущены, но завершение не получено. &gt; 0 при
 *       живом потоке — проверить DLT (payments.events.dlt /
 *       orders.events.dlt) и логи «PaymentRefunded».</li>
 * </ul>
 *
 * <p>Тот же счёт виден в Prometheus: mq_saga_compensations_total
 * {service, phase=initiated|completed, reason}.
 */
@Component
@ConditionalOnProperty(prefix = "app.kafka", name = "enabled", havingValue = "true")
public class SagaRecoveryStatus implements RecoveryStatusProvider {

    private final SagaMetrics sagaMetrics;

    public SagaRecoveryStatus(SagaMetrics sagaMetrics) {
        this.sagaMetrics = sagaMetrics;
    }

    @Override
    public String name() {
        return "saga";
    }

    @Override
    public Map<String, Object> status() {
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("initiated", sagaMetrics.initiatedByReason());
        out.put("completed", sagaMetrics.completedByReason());
        out.put("pending", sagaMetrics.pendingTotal());
        return out;
    }
}
