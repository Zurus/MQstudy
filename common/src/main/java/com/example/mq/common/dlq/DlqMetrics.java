package com.example.mq.common.dlq;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tags;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.EnumMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;

/**
 * Этап 8C: метрики poison/DLQ/replay (Micrometer, регистрируются в
 * MeterRegistry сервиса — actuator отдаёт их через
 * {@code /actuator/metrics/mq.*}, контроллер — через
 * {@code GET /internal/dlq/metrics}).
 *
 * <p>Метрики (тег {@code topic} — DLT-топик для DLQ-метрик, исходный топик
 * для обработанных):
 * <ul>
 *   <li>{@code mq.dlq.events} (counter, теги topic+reason) — сколько
 *       сообщений ушло в DLT и ПОЧЕМУ (DlqReasons-коды);</li>
 *   <li>{@code mq.processed.messages} (counter, теги topic+outcome) — все
 *       принятые сообщения: SUCCESS (обработано), DUPLICATE (повторно
 *       обработано — маркер eventId уже был; это и есть «количество
 *       повторно обработанных сообщений»), SKIPPED (тип не для меня);</li>
 *   <li>{@code mq.replay.messages} (counter) — сколько записей реплицировано
 *       из DLT обратно в исходный топик (операция replay);</li>
 *   <li>{@code mq.replay.operations} (counter) — сколько раз вызывали replay;</li>
 *   <li>{@code mq.dlq.dropped} (counter, тег topic) — сообщения, сброшенные
 *       (ack без обработки), когда сама DLT недоступна N раз подряд
 *       (защита партиции от head-of-line блокировки);</li>
 *   <li>{@code mq.dlq.size} (gauge, тег topic) — сколько записей сейчас в
 *       DLT-топике (endOffset - beginningOffset; Kafka не удаляет записи
 *       при replay — см. README «Этап 8C»);</li>
 *   <li>{@code mq.dlq.error.rate} (gauge, тег topic) — dlq.events /
 *       processed.messages по исходному топику (доля мёртвых в поступивших).</li>
 * </ul>
 */
public class DlqMetrics {

    /** Исход обработки сообщения consumer'ом. */
    public enum Outcome {
        /** Бизнес-операция выполнена, offset закоммичен. */
        SUCCESS,
        /** Дубликат: eventId уже был обработан — no-op (idempotency). */
        DUPLICATE,
        /** Тип события не для этого сервиса (полиглотный топик) — skip. */
        SKIPPED
    }

    private final MeterRegistry registry;

    /** Счётчики по (topic, reason) / (topic, outcome) — храним ссылки. */
    private final Map<String, io.micrometer.core.instrument.Counter> dlqByTopicReason =
            new ConcurrentHashMap<>();
    private final Map<String, io.micrometer.core.instrument.Counter> processedByTopicOutcome =
            new ConcurrentHashMap<>();
    private final Map<String, io.micrometer.core.instrument.Counter> droppedByTopic =
            new ConcurrentHashMap<>();

    private final io.micrometer.core.instrument.Counter replayOperations;

    /** Суммарное число реплицированных записей (reader не ходит по теги). */
    private final java.util.concurrent.atomic.LongAdder replayMessagesTotal =
            new java.util.concurrent.atomic.LongAdder();

    /** dlq.size: supplier на каждый DLT-топик (реализация DlqReplayer). */
    private final Map<String, Supplier<Long>> sizeSuppliers = new ConcurrentHashMap<>();

    public DlqMetrics(MeterRegistry registry) {
        this.registry = registry;
        this.replayOperations = registry.counter("mq.replay.operations");
    }

    /** Сообщение ушло в DLT (тег reason — DlqReasons-код). */
    public void recordDlq(String dltTopic, String reasonCode) {
        dlqByTopicReason.computeIfAbsent(dltTopic + "|" + reasonCode, k ->
                registry.counter("mq.dlq.events", Tags.of("topic", dltTopic, "reason", reasonCode)))
                .increment();
    }

    /** Принятое сообщение (outcome: SUCCESS / DUPLICATE / SKIPPED). */
    public void recordProcessed(String sourceTopic, Outcome outcome) {
        processedByTopicOutcome.computeIfAbsent(sourceTopic + "|" + outcome, k ->
                registry.counter("mq.processed.messages",
                        Tags.of("topic", sourceTopic, "outcome", outcome.name())))
                .increment();
    }

    /** Запись реплицирована из DLT обратно в исходный топик. */
    public void recordReplayMessage(String dltTopic) {
        registry.counter("mq.replay.messages", Tags.of("topic", dltTopic)).increment();
        replayMessagesTotal.increment();
    }

    /** Вызвана операция replay. */
    public void recordReplayOperation() {
        replayOperations.increment();
    }

    /** DLT недоступна N раз подряд — сообщение сброшено, партиция свободна. */
    public void recordDropped(String dltTopic) {
        droppedByTopic.computeIfAbsent(dltTopic, k ->
                registry.counter("mq.dlq.dropped", Tags.of("topic", k))).increment();
    }

    // ============================ ЧТЕНИЕ (для /internal/dlq/metrics) ============================

    /**
     * Регистрирует gauge {@code mq.dlq.size} для DLT-топика: supplier
     * вычисляется при чтении метрики (DlqReplayer.size()).
     */
    public void registerDlqSize(String dltTopic, Supplier<Long> sizeSupplier) {
        sizeSuppliers.put(dltTopic, sizeSupplier);
        Gauge.builder(
                "mq.dlq.size",
                () -> {
                    Long v = sizeSupplier.get();
                    return v == null ? 0.0 : v.doubleValue();
                })
                .tags(Tags.of("topic", dltTopic))
                .description("Records currently in the dead-letter topic")
                .register(registry);
    }

    public long dlqEvents(String dltTopic) {
        long total = 0;
        for (Map.Entry<String, io.micrometer.core.instrument.Counter> e : dlqByTopicReason.entrySet()) {
            if (e.getKey().startsWith(dltTopic + "|")) {
                total += (long) e.getValue().count();
            }
        }
        return total;
    }

    public long processedCount(String sourceTopic, Outcome outcome) {
        var c = processedByTopicOutcome.get(sourceTopic + "|" + outcome);
        return c == null ? 0 : (long) c.count();
    }

    public long processedTotal(String sourceTopic) {
        long total = 0;
        for (Map.Entry<String, io.micrometer.core.instrument.Counter> e : processedByTopicOutcome.entrySet()) {
            if (e.getKey().startsWith(sourceTopic + "|")) {
                total += (long) e.getValue().count();
            }
        }
        return total;
    }

    public long dropped(String dltTopic) {
        var c = droppedByTopic.get(dltTopic);
        return c == null ? 0 : (long) c.count();
    }

    public long replayMessages() {
        return replayMessagesTotal.sum();
    }

    public long replayOperations() {
        return (long) replayOperations.count();
    }

    /**
     * DLQ error rate по исходному топику: доля записей, ушедших в DLT,
     * от всех принятых (0.0, если ничего не принималось).
     */
    public BigDecimal errorRate(String sourceTopic) {
        long processed = processedTotal(sourceTopic);
        if (processed == 0) {
            return BigDecimal.ZERO;
        }
        long dlq = dlqEvents(sourceTopic + ".dlt");
        return BigDecimal.valueOf(dlq)
                .divide(BigDecimal.valueOf(processed), 4, RoundingMode.HALF_UP);
    }

    /** Текущий размер DLT (или null, если supplier не зарегистрирован/недоступен). */
    public Long dlqSize(String dltTopic) {
        Supplier<Long> s = sizeSuppliers.get(dltTopic);
        return s == null ? null : s.get();
    }

    /**
     * Этап 8F: снимок размеров ВСЕХ зарегистрированных DLT-топиков
     * (topic -&gt; размер; null, если брокера в момент запроса нет).
     * Используется GET /internal/recovery — сводка «где копятся мёртвые».
     */
    public Map<String, Long> dlqSizes() {
        Map<String, Long> out = new LinkedHashMap<>();
        for (Map.Entry<String, Supplier<Long>> e : sizeSuppliers.entrySet()) {
            out.put(e.getKey(), e.getValue().get());
        }
        return out;
    }
}
