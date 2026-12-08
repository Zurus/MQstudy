package com.example.mq.common.metrics;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tags;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Этап 10: метрики saga-компенсаций (координатор — order-service).
 *
 * <p>По ним оператор видит, КАКИЕ компенсации были запущены и завершены
 * (тег reason — причина: out_of_stock и т.п.):
 *
 * <ul>
 *   <li>{@code mq.saga.compensations} (counter) — теги {@code service},
 *       {@code phase} (initiated / completed), {@code reason}
 *       (для completed — reason начальной компенсации, если известен).</li>
 * </ul>
 *
 * <p>Семантика: <b>initiated</b> — order-service принял InventoryFailed для
 * оплаченного заказа и опубликовал OrderCancelled (компенсация запущена);
 * <b>completed</b> — PaymentRefunded получен, заказ CANCELLED (компенсация
 * завершена). Тег <b>reason</b> в обоих фазах — ОДНАКОВОВЫЙ: причина сбоя
 * инвентаря из InventoryFailed (например {@code out_of_stock}); в
 * {@code completed} он подтягивается из маркера saga-события (таблица
 * processed_saga_events.reason, этап 10). Поэтому
 * initiated(reason) − completed(reason) &gt; 0 — «висящая» компенсация
 * (запущена, но возврат денег ещё не подтверждён) — инцидент.
 */
public class SagaMetrics {

    private final String service;
    private final MeterRegistry registry;
    private final ConcurrentHashMap<String, AtomicLong> initiatedByReason =
            new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, AtomicLong> completedByReason =
            new ConcurrentHashMap<>();

    public SagaMetrics(MeterRegistry registry, String service) {
        this.service = service;
        this.registry = registry;
    }

    /**
     * Компенсация запущена (PAID -> CANCELLING + OrderCancelled).
     *
     * @param reason причина сбоя из InventoryFailed (тег reason; null -> "unknown")
     */
    public void recordInitiated(String reason) {
        String r = reason == null ? "unknown" : reason;
        counter("initiated", r).increment();
        initiatedByReason.computeIfAbsent(r, k -> new AtomicLong()).incrementAndGet();
    }

    /**
     * Компенсация завершена (CANCELLING -> CANCELLED по PaymentRefunded).
     *
     * @param reason причина начальной компенсации (та же, что в initiated;
     *               order-service подтягивает её из маркера INVENTORY_FAILED;
     *               неизвестна — null -> "unknown")
     */
    public void recordCompleted(String reason) {
        String r = reason == null ? "unknown" : reason;
        counter("completed", r).increment();
        completedByReason.computeIfAbsent(r, k -> new AtomicLong()).incrementAndGet();
    }

    private Counter counter(String phase, String reason) {
        return Counter.builder("mq.saga.compensations")
                .tags(Tags.of("service", service, "phase", phase, "reason", reason))
                .description("Saga compensations: initiated (OrderCancelled published) "
                        + "/ completed (PaymentRefunded processed)")
                .register(registry);
    }

    /** initiated по reason (для /internal-сводок и тестов). */
    public long initiated(String reason) {
        AtomicLong a = initiatedByReason.get(reason == null ? "unknown" : reason);
        return a == null ? 0 : a.get();
    }

    /** completed по reason. */
    public long completed(String reason) {
        AtomicLong a = completedByReason.get(reason == null ? "unknown" : reason);
        return a == null ? 0 : a.get();
    }

    // ============================ СВОДКИ (этап 10: recovery/инцидент) ============================

    /** initiated по всем причинам (снимок; для GET /internal/recovery). */
    public java.util.Map<String, Long> initiatedByReason() {
        return snapshot(initiatedByReason);
    }

    /** completed по всем причинам (снимок; для GET /internal/recovery). */
    public java.util.Map<String, Long> completedByReason() {
        return snapshot(completedByReason);
    }

    /**
     * Всего компенсаций запущено (все причины). Для сводки «сколько
     * компенсаций было за период».
     */
    public long initiatedTotal() {
        return initiatedByReason.values().stream().mapToLong(AtomicLong::get).sum();
    }

    /** Всего компенсаций завершено (все причины). */
    public long completedTotal() {
        return completedByReason.values().stream().mapToLong(AtomicLong::get).sum();
    }

    /**
     * «Висящие» компенсации: запущены, но завершение (PaymentRefunded) ещё
     * не получено. &gt; 0 при живом потоке компенсаций — сигнал внимания
     * (возврат денег в пути или потерялPaymentRefunded — смотреть DLT
     * payments.events.dlt / orders.events.dlt).
     */
    public long pendingTotal() {
        return Math.max(0L, initiatedTotal() - completedTotal());
    }

    private static java.util.Map<String, Long> snapshot(ConcurrentHashMap<String, AtomicLong> src) {
        java.util.TreeMap<String, Long> out = new java.util.TreeMap<>();
        src.forEach((k, v) -> out.put(k, v.get()));
        return java.util.Collections.unmodifiableMap(out);
    }
}
