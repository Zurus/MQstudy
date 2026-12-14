package com.example.mq.analytics.streams;

import com.example.mq.analytics.AnalyticsProperties;
import org.apache.kafka.streams.Topology;
import org.springframework.stereotype.Component;

/**
 * ЗАГЛУШКА (ветка learn, P5c): streams-топология вырезана —
 * вернётся в задаче 36 (агрегаты + windows/late — задача 37).
 *
 * <p>Эталон (тег reference/v1.0):
 * <pre>git show reference/v1.0:analytics-service/src/main/java/com/example/mq/analytics/streams/AnalyticsTopology.java</pre>
 *
 * <p>Было в эталоне:
 *
 * <pre>
 *  orders.events ──> [parse] ─┬─ (productId? ) ─> [wm store orders-event-time]
 *                              │                       │ (lookup-join по товару)
 *                              │                       v
 *                              │        [late?] ──late──> analytics.late
 *                              │         |ok
 *                              v         v
 *                           [ordersAll] ──> product-order-counts (store)
 *                                │  ──> order-status-counts (store)
 *                                │  ──> order-windows (window store)
 *  payments.events ─> [parse] ──> late-check ─> [paymentsOk]
 *                                │  ──> product-paid-count / product-paid-total
 *                                │  ──> paid-total (store, key=TOTAL)
 *                                v
 *  join(orderCounts + paidTotal + paidCount) ──> product-stats-final (store)
 *                                │
 *                                v
 *                 analytics.product.stats / status.counts /
 *                 paid.total / order.windows (outgoing-топики)
 * </pre>
 *
 * <p>Все агрегаты — count/sum (ассоциативные, коммутативные): пересчёт
 * с нуля (replay) даёт тот же результат, что и инкрементальный.
 *
 * <p>Заглушка сохраняет публичный API; {@link #build} —
 * UnsupportedOperationException («задача 36»).
 */
@Component
public class AnalyticsTopology {

    private final com.fasterxml.jackson.databind.ObjectMapper json;

    public AnalyticsTopology(com.fasterxml.jackson.databind.ObjectMapper json) {
        this.json = json;
    }

    /**
     * Топология: parse → late-check (event-time watermark + grace) →
     * агрегаты (product-order-counts, order-status-counts,
     * order-windows, product-paid-*, paid-total) →
     * product-stats-final → outgoing-топики.
     */
    public Topology build(AnalyticsProperties props, StreamsMetricsState metrics) {
        // заглушка: задача 36 — KStream → parse → KTable (watermark) →
        // join/reduce/aggregate → product.stats/paid.total; окна + late — 37
        throw new UnsupportedOperationException(
                "задача 36: streams-топология (parse -> watermark/late -> "
                        + "join/aggregate -> outgoing-топики)");
    }
}
