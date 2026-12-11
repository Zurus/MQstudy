package com.example.mq.analytics.streams;

import com.example.mq.analytics.AnalyticsProperties;
import com.example.mq.common.KafkaConstants;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.Joined;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.KTable;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Named;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.kstream.TimeWindows;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.streams.state.WindowStore;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.time.Duration;

/**
 * Топология analytics-service (этап 16).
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
 * <p>Все агрегаты — count/sum (ассоциативные, коммутативные): пересчёт с нуля
 * (replay) даёт тот же результат, что и инкрементальный — «смаза» нет.
 */
@Component
public class AnalyticsTopology {

    private final com.fasterxml.jackson.databind.ObjectMapper json;

    public AnalyticsTopology(com.fasterxml.jackson.databind.ObjectMapper json) {
        this.json = json;
    }

    public Topology build(AnalyticsProperties props, StreamsMetricsState metrics) {
        StreamsBuilder builder = new StreamsBuilder();

        Serde<String> str = Serdes.String();
        Serde<Long> lng = Serdes.Long();
        Serde<BigDecimal> dec = JsonSerde.of(BigDecimal.class, json);
        Serde<ProductStats> stats = JsonSerde.of(ProductStats.class, json);
        Serde<OrderWindowStat> win = JsonSerde.of(OrderWindowStat.class, json);
        // Серде EventView нужен Joined (KStream-сторона lookup-join'а)
        Serde<EventView> eventViewSerde = JsonSerde.of(EventView.class, json);

        Consumed<String, String> consumed = Consumed.<String, String>with(str, str)
                .withTimestampExtractor(new EnvelopeTimestampExtractor(json));
        Produced<String, String> producedStr = Produced.<String, String>with(str, str);

        // ================= ORDERS =================

        KStream<String, String> ordersRaw = builder.stream(props.inputOrdersTopic(), consumed)
                .peek((k, v) -> metrics.onInput());

        KStream<String, EventView> orders = ordersRaw
                .map((k, v) -> KeyValue.pair(k, EventView.parse(k, v, json)))
                .peek((k, v) -> metrics.onRecordProcessed(System.currentTimeMillis() - v.eventTimeMs()));

        // Late-проверка: watermark = max(eventTime) по товару (store).
        // Событие опоздало, если eventTime + grace < watermark (LateCheck).
        KStream<String, EventView> ordersWithProduct = orders
                .filter((k, v) -> v.productId() != null && v.eventTimeMs() > 0);
        KTable<String, Long> ordersWatermark = ordersWithProduct
                .map((k, v) -> KeyValue.pair(v.productId(), v.eventTimeMs()))
                .groupByKey(Grouped.<String, Long>with(str, lng))
                .reduce(Math::max,
                        Materialized.<String, Long, KeyValueStore<Bytes, byte[]>>as(AnalyticsTopics.STORE_ORDERS_WATERMARK)
                                .withValueSerde(lng));
        KStream<String, EventView> ordersChecked = ordersWithProduct
                .selectKey((k, v) -> v.productId())
                .join(ordersWatermark,
                        (ev, wm) -> ev.withLate(LateCheck.isLate(ev.eventTimeMs(), wm, props.lateGraceMs())),
                        Joined.<String, EventView, Long>with(str, eventViewSerde, lng, "orders-late-check"));
        KStream<String, EventView> ordersOk =
                ordersChecked.filter((k, v) -> !v.late(), Named.as("orders-ok"));
        KStream<String, EventView> ordersLate =
                ordersChecked.filter((k, v) -> v.late(), Named.as("orders-late"));
        ordersLate.peek((k, v) -> metrics.onLate())
                .map((k, v) -> KeyValue.pair(k, v.originalJson()))
                .to(props.outputTopic(AnalyticsTopics.LATE), producedStr);
        // События без productId/времени не участвуют в late-проверке — идут сразу.
        KStream<String, EventView> ordersBypass = orders
                .filter((k, v) -> v.productId() == null || v.eventTimeMs() == 0);
        KStream<String, EventView> ordersAll = ordersOk.merge(ordersBypass);

        // --- заказов на товар (OrderCreated) ---
        KTable<String, Long> productOrderCounts = ordersAll
                .filter((k, v) -> KafkaConstants.EVENT_ORDER_CREATED.equals(v.eventType()))
                .map((k, v) -> KeyValue.pair(v.productId(), 1L))
                .groupByKey(Grouped.<String, Long>with(str, lng))
                .aggregate(() -> 0L, (k, c, aggr) -> aggr + c,
                        Materialized.<String, Long, KeyValueStore<Bytes, byte[]>>as(AnalyticsTopics.STORE_PRODUCT_ORDER_COUNTS)
                                .withValueSerde(lng));

        // --- заказов по статусам ---
        KTable<String, Long> statusCounts = ordersAll
                .filter((k, v) -> v.status() != null)
                .map((k, v) -> KeyValue.pair(v.status(), 1L))
                .groupByKey(Grouped.<String, Long>with(str, lng))
                .count(Materialized.<String, Long, KeyValueStore<Bytes, byte[]>>as(AnalyticsTopics.STORE_ORDER_STATUS_COUNTS)
                        .withValueSerde(lng));

        // --- оконный агрегат: заказов на товар за окно (event time) ---
        ordersAll
                .filter((k, v) -> KafkaConstants.EVENT_ORDER_CREATED.equals(v.eventType())
                        && v.productId() != null)
                .map((k, v) -> KeyValue.pair(v.productId(), 1L))
                .groupByKey(Grouped.<String, Long>with(str, lng))
                .windowedBy(TimeWindows.ofSizeAndGrace(
                        Duration.ofMillis(props.windowSizeMs()), Duration.ofMillis(props.windowGraceMs())))
                .aggregate(() -> 0L, (k, c, aggr) -> aggr + c,
                        Materialized.<String, Long, WindowStore<Bytes, byte[]>>as(AnalyticsTopics.STORE_ORDER_WINDOWS)
                                .withValueSerde(lng))
                .toStream()
                .map((w, c) -> KeyValue.pair(w.key(),
                        new OrderWindowStat(w.key(), w.window().start(), w.window().end(), c)))
                .peek((k, v) -> metrics.onOutput())
                .to(props.outputTopic(AnalyticsTopics.ORDER_WINDOWS),
                        Produced.<String, OrderWindowStat>with(str, win));

        // ================= PAYMENTS =================

        KStream<String, String> paymentsRaw = builder.stream(props.inputPaymentsTopic(), consumed)
                .peek((k, v) -> metrics.onInput());

        KStream<String, EventView> payments = paymentsRaw
                .map((k, v) -> KeyValue.pair(k, EventView.parse(k, v, json)))
                .peek((k, v) -> metrics.onRecordProcessed(System.currentTimeMillis() - v.eventTimeMs()));

        KStream<String, EventView> paymentsWithProduct = payments
                .filter((k, v) -> v.productId() != null && v.eventTimeMs() > 0);
        KTable<String, Long> paymentsWatermark = paymentsWithProduct
                .map((k, v) -> KeyValue.pair(v.productId(), v.eventTimeMs()))
                .groupByKey(Grouped.<String, Long>with(str, lng))
                .reduce(Math::max,
                        Materialized.<String, Long, KeyValueStore<Bytes, byte[]>>as(AnalyticsTopics.STORE_PAYMENTS_WATERMARK)
                                .withValueSerde(lng));
        KStream<String, EventView> paymentsChecked = paymentsWithProduct
                .selectKey((k, v) -> v.productId())
                .join(paymentsWatermark,
                        (ev, wm) -> ev.withLate(LateCheck.isLate(ev.eventTimeMs(), wm, props.lateGraceMs())),
                        Joined.<String, EventView, Long>with(str, eventViewSerde, lng, "payments-late-check"));
        KStream<String, EventView> paymentsOk =
                paymentsChecked.filter((k, v) -> !v.late(), Named.as("payments-ok"));
        KStream<String, EventView> paymentsLate =
                paymentsChecked.filter((k, v) -> v.late(), Named.as("payments-late"));
        paymentsLate.peek((k, v) -> metrics.onLate())
                .map((k, v) -> KeyValue.pair(k, v.originalJson()))
                .to(props.outputTopic(AnalyticsTopics.LATE), producedStr);
        KStream<String, EventView> paymentsBypass = payments
                .filter((k, v) -> v.productId() == null || v.eventTimeMs() == 0);
        KStream<String, EventView> paymentsAll = paymentsOk.merge(paymentsBypass);

        KStream<String, EventView> paymentsCompleted = paymentsAll
                .filter((k, v) -> KafkaConstants.EVENT_PAYMENT_COMPLETED.equals(v.eventType()));

        // --- оплачено: количество и сумма на товар ---
        KTable<String, Long> productPaidCount = paymentsCompleted
                .map((k, v) -> KeyValue.pair(v.productId(), 1L))
                .groupByKey(Grouped.<String, Long>with(str, lng))
                .aggregate(() -> 0L, (k, c, aggr) -> aggr + c,
                        Materialized.<String, Long, KeyValueStore<Bytes, byte[]>>as(AnalyticsTopics.STORE_PRODUCT_PAID_COUNT)
                                .withValueSerde(lng));

        KTable<String, BigDecimal> productPaidTotal = paymentsCompleted
                .filter((k, v) -> v.amount() != null)
                .map((k, v) -> KeyValue.pair(v.productId(), v.amount()))
                .groupByKey(Grouped.<String, BigDecimal>with(str, dec))
                .aggregate(() -> BigDecimal.ZERO, (k, v, aggr) -> aggr.add(v),
                        Materialized.<String, BigDecimal, KeyValueStore<Bytes, byte[]>>as(AnalyticsTopics.STORE_PRODUCT_PAID_TOTAL)
                                .withValueSerde(dec));

        // --- суммарная оплаченная сумма (глобально, key=TOTAL) ---
        KTable<String, BigDecimal> paidTotal = paymentsCompleted
                .filter((k, v) -> v.amount() != null)
                .map((k, v) -> KeyValue.pair(AnalyticsTopics.TOTAL_KEY, v.amount()))
                .groupByKey(Grouped.<String, BigDecimal>with(str, dec))
                .reduce(BigDecimal::add,
                        Materialized.<String, BigDecimal, KeyValueStore<Bytes, byte[]>>as(AnalyticsTopics.STORE_PAID_TOTAL)
                                .withValueSerde(dec));

        // ================= JOIN: итоговая статистика по товару =================

        KTable<String, ProductStats> joined = productOrderCounts
                .join(productPaidTotal,
                        (cnt, tot) -> new ProductStats(null, nz(cnt), 0L, nzMoney(tot), null),
                        Materialized.<String, ProductStats, KeyValueStore<Bytes, byte[]>>as(AnalyticsTopics.STORE_PRODUCT_STATS)
                                .withValueSerde(stats));
        KTable<String, ProductStats> finalStats = joined
                .join(productPaidCount,
                        (st, pc) -> new ProductStats(null, st.getOrderCount(), nz(pc),
                                st.getPaidTotal(), null),
                        Materialized.<String, ProductStats, KeyValueStore<Bytes, byte[]>>as(AnalyticsTopics.STORE_PRODUCT_STATS_FINAL)
                                .withValueSerde(stats));

        finalStats.toStream()
                .map((k, v) -> KeyValue.pair(k, new ProductStats(
                        k, v.getOrderCount(), v.getPaidCount(), v.getPaidTotal(), null)))
                .peek((k, v) -> metrics.onOutput())
                .to(props.outputTopic(AnalyticsTopics.PRODUCT_STATS), Produced.<String, ProductStats>with(str, stats));

        statusCounts.toStream()
                .peek((k, v) -> metrics.onOutput())
                .to(props.outputTopic(AnalyticsTopics.STATUS_COUNTS), Produced.<String, Long>with(str, lng));

        paidTotal.toStream()
                .peek((k, v) -> metrics.onOutput())
                .to(props.outputTopic(AnalyticsTopics.PAID_TOTAL), Produced.<String, BigDecimal>with(str, dec));

        return builder.build();
    }

    private static long nz(Long v) {
        return v == null ? 0L : v;
    }

    private static BigDecimal nzMoney(BigDecimal v) {
        return v == null ? BigDecimal.ZERO : v;
    }
}
