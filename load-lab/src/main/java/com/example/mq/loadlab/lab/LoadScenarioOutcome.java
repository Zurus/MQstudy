package com.example.mq.loadlab.lab;

import com.example.mq.common.metrics.ConsumerMetrics;
import com.example.mq.common.resilience.CircuitBreaker;

import java.util.Map;

/**
 * Этап 14: итог одного нагрузочного сценария — все метрики, которые
 * сценарий обязан показать (см. README «Этап 14: метрики»):
 *
 * <ul>
 *   <li><b>доставка:</b> produced / rawDeliveries / uniqueEffects /
 *       duplicatesDelivered / dltCount / lost — потеряно ли что-то,
 *       есть ли дубли доставки (и «погасила» ли их идемпотентность);</li>
 *   <li><b>нагрузка:</b> throughput (peak/avg msg/sec), e2e latency
 *       (p50/p95/p99), peakLag/endLag — копился ли backlog и рассосался ли;</li>
 *   <li><b>распределение:</b> perMember — как consumer group разделила
 *       нагрузку между членами;</li>
 *   <li><b>защита зависимостей:</b> gatewayCalls (реальных обращений к
 *       шлюзу), breakerRejected (fail-fast), limiterWaitMs (сколько
 *       consumer'ы ждали rate limiter).</li>
 * </ul>
 *
 * <p>Инвариант всех «здоровых» сценариев:
 * {@code uniqueEffects + dltCount == produced} и {@code lost == 0}.
 */
public record LoadScenarioOutcome(
        String scenario,
        long produced,
        long rawDeliveries,
        long uniqueEffects,
        long duplicatesDelivered,
        long dltCount,
        long lost,
        long peakLag,
        long endLag,
        long durationMs,
        long throughputPeakPerSec,
        double throughputAvgPerSec,
        long e2eCount,
        long e2eP50Ms,
        long e2eP95Ms,
        long e2eP99Ms,
        Map<String, Long> perMember,
        int gatewayCalls,
        int gatewayFailures,
        long breakerRejected,
        CircuitBreaker.State maxBreakerState,
        long limiterWaitMs,
        ConsumerMetrics metrics) {

    /** Человекочитаемый отчёт (печатаем в консоль и в IT). */
    public String summary() {
        StringBuilder sb = new StringBuilder();
        sb.append("=== Load scenario: ").append(scenario).append(" ===\n");
        sb.append(String.format("  produced=%d  rawDeliveries=%d  uniqueEffects=%d  dlt=%d  lost=%d%n",
                produced, rawDeliveries, uniqueEffects, dltCount, lost));
        sb.append(String.format("  duplicatesDelivered=%d  (at-least-once: дубли доставки, " +
                "идемпотентность по eventId погасила их до business-эффекта)%n", duplicatesDelivered));
        sb.append(String.format("  duration=%d ms  throughput: peak=%d msg/s, avg=%.1f msg/s%n",
                durationMs, throughputPeakPerSec, throughputAvgPerSec));
        sb.append(String.format("  e2e latency (n=%d): p50=%d ms  p95=%d ms  p99=%d ms%n",
                e2eCount, e2eP50Ms, e2eP95Ms, e2eP99Ms));
        sb.append(String.format("  lag: peak=%d  end=%d  (backlog копился в брокере и рассосался)%n",
                peakLag, endLag));
        sb.append("  per member processed: ").append(perMember).append('\n');
        sb.append(String.format("  gateway: calls=%d failures=%d  breaker: maxState=%s rejected=%d  " +
                "rateLimiterWait=%d ms%n",
                gatewayCalls, gatewayFailures, maxBreakerState, breakerRejected, limiterWaitMs));
        return sb.toString();
    }
}
