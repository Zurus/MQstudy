package com.example.mq.common.dlq;

import io.micrometer.core.instrument.MeterRegistry;

import java.math.BigDecimal;
import java.util.Map;
import java.util.function.Supplier;

/**
 * ЗАГЛУШКА (ветка learn, P5b): метрики DLT вырезаны — вернутся в задаче 24.
 *
 * <p>Эталон (тег reference/v1.0):
 * <pre>git show reference/v1.0:common/src/main/java/com/example/mq/common/dlq/DlqMetrics.java</pre>
 *
 * <p>Было в эталоне: счётчики mq.dlq.events (теги dlt-topic, reason),
 * mq.dlq.processed (теги source-topic, outcome), mq.dlq.dropped,
 * mq.replay.operations / mq.replay.messages, gauge mq.dlq.size (supplier
 * на каждый DLT-топик, реализация DlqReplayer) и error-rate по источнику.
 *
 * <p>Заглушка сохраняет публичный API (KafkaConsumerPipeline, DlqReplayer,
 * DlqReplayController, RecoveryController, бёны в KafkaConfig'ах
 * компилируются без изменений), записи и gauge-регистрации — no-op,
 * чтение — нулевые значения. {@link Outcome} — контракт pipeline'а, остаётся.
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

    public DlqMetrics(MeterRegistry registry) {
        // заглушка: задача 24 — счётчики mq.dlq.* / mq.replay.*
    }

    /** Сообщение ушло в DLT (тег reason — DlqReasons-код). */
    public void recordDlq(String dltTopic, String reasonCode) {
        // заглушка: задача 24
    }

    /** Сообщение из DLT обработано (replay или ручной разбор). */
    public void recordProcessed(String sourceTopic, Outcome outcome) {
        // заглушка: задача 24
    }

    /** Одна запись DLT перепубликована replay'ем в исходный топик. */
    public void recordReplayMessage(String dltTopic) {
        // заглушка: задача 24
    }

    /** Операция replay (один запрос /internal/dlq/{topic}/replay). */
    public void recordReplayOperation() {
        // заглушка: задача 24
    }

    /** Запись DLT отброшена (повреждённая/старая — не перепубликовать). */
    public void recordDropped(String dltTopic) {
        // заглушка: задача 24
    }

    /** Gauge mq.dlq.size на DLT-топик (supplier ходит в брокер при scrape). */
    public void registerDlqSize(String dltTopic, Supplier<Long> sizeSupplier) {
        // заглушка: задача 24
    }

    /** Всего записей в DLT по (topic, reason) с запуска. */
    public long dlqEvents(String dltTopic) {
        return 0;
    }

    /** Обработано записей DLT по (source, outcome) с запуска. */
    public long processedCount(String sourceTopic, Outcome outcome) {
        return 0;
    }

    /** Обработано записей DLT по source с запуска (все outcome). */
    public long processedTotal(String sourceTopic) {
        return 0;
    }

    /** Отброшено записей по DLT-топику с запуска. */
    public long dropped(String dltTopic) {
        return 0;
    }

    /** Всего записей, перепубликованных replay'ем. */
    public long replayMessages() {
        return 0;
    }

    /** Всего операций replay. */
    public long replayOperations() {
        return 0;
    }

    /** Доля ошибок: dlq(source) / (dlq(source) + processed(source)). */
    public BigDecimal errorRate(String sourceTopic) {
        return BigDecimal.ZERO;
    }

    /** Текущий размер DLT (null, если supplier не зарегистрирован). */
    public Long dlqSize(String dltTopic) {
        return null;
    }

    /** Размеры всех зарегистрированных DLT (topic -> size). */
    public Map<String, Long> dlqSizes() {
        return Map.of();
    }
}
