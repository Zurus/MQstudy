package com.example.mq.common.metrics;

import io.micrometer.core.instrument.MeterRegistry;

/**
 * ЗАГЛУШКА (ветка learn, P5b): метрики ПРОДЮСЕРОВ вырезаны —
 * вернутся в задаче 24.
 *
 * <p>Эталон (тег reference/v1.0):
 * <pre>git show reference/v1.0:common/src/main/java/com/example/mq/common/metrics/ProducerMetrics.java</pre>
 *
 * <p>Было в эталоне: счётчик {@code mq.producer.messages.sent}
 * (теги service, destination) — растёт только после подтверждения
 * публикации брокером (RabbitMQ — publisher confirm, Kafka — acks=all);
 * totalSent() — сумма для тестов/отладки.
 *
 * <p>Заглушка сохраняет публичный API (publisher'ы и бёны сервисов
 * компилируются без изменений), записи — no-op, чтение — нулевые значения.
 */
public class ProducerMetrics {

    private final MeterRegistry registry;
    private final String service;

    public ProducerMetrics(MeterRegistry registry, String service) {
        this.registry = registry;
        this.service = service;
    }

    /**
     * Успешно опубликованное (подтверждённое брокером) сообщение.
     *
     * @param destination топик Kafka или exchange RabbitMQ
     */
    public void recordSent(String destination) {
        // заглушка: задача 24 — счётчик mq.producer.messages.sent
    }

    /** Чтение для тестов: всего отправлено с запуска (все destination). */
    public long totalSent() {
        return 0;
    }
}
