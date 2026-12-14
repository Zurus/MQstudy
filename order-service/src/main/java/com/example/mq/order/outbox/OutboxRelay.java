package com.example.mq.order.outbox;

import com.example.mq.common.metrics.OutboxMetrics;
import com.example.mq.order.persistence.OutboxEntryRepository;
import com.example.mq.order.simulator.OutboxFaultSimulator;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.concurrent.atomic.AtomicBoolean;

/**
 * ЗАГЛУШКА (ветка learn, P5): outbox-релей вырезан (задачи 17, 27, 28).
 *
 * <p>Эталон (полный relay: PENDING/FAILED, backoff, transactional-путь,
 * pause/resume, метрики, тег reference/v1.0):
 * <pre>
 *   git show reference/v1.0:order-service/src/main/java/com/example/mq/order/outbox/OutboxRelay.java
 * </pre>
 *
 * <p>Скелет сохранён: класс, @Component (Kafka-режим), конструктор,
 * @Scheduled poll() и pause/resume (используют их OutboxFaultSimulatorController
 * и OutboxRecoveryStatus). poll() — red с наводящим сообщением.
 */
@Component
@ConditionalOnProperty(prefix = "app.kafka", name = "enabled", havingValue = "true")
public class OutboxRelay {

    private final OutboxEntryRepository outbox;
    private final OrderEventSender sender;
    private final ObjectMapper objectMapper;
    private final OutboxProperties properties;
    private final OutboxFaultSimulator faultSimulator;
    private final OutboxMetrics metrics;
    private final KafkaTemplate<String, String> kafka;
    private final ObjectProvider<TransactionTemplate> kafkaTransactionTemplate;

    /** Учебный «stop the world» (тесты/демо): relay не трогает таблицу. */
    private final AtomicBoolean paused = new AtomicBoolean(false);

    public OutboxRelay(OutboxEntryRepository outbox,
                       OrderEventSender sender,
                       ObjectMapper objectMapper,
                       OutboxProperties properties,
                       OutboxFaultSimulator faultSimulator,
                       OutboxMetrics metrics,
                       KafkaTemplate<String, String> kafka,
                       ObjectProvider<TransactionTemplate> kafkaTransactionTemplate) {
        this.outbox = outbox;
        this.sender = sender;
        this.objectMapper = objectMapper;
        this.properties = properties;
        this.faultSimulator = faultSimulator;
        this.metrics = metrics;
        this.kafka = kafka;
        this.kafkaTransactionTemplate = kafkaTransactionTemplate;
    }

    @Scheduled(fixedDelayString = "${app.outbox.poll-interval:500}")
    public void poll() {
        if (paused.get()) {
            return;
        }
        throw new UnsupportedOperationException(
                "задача 17: outbox-паттерн — relay: периодически читать PENDING-записи outbox "
                        + "и публиковать их события в Kafka (key=orderId, заголовок x-event-type), "
                        + "обновлять статус/attempt/published_at (задачи 27/28 — FAILED/replay)");
    }

    /** Учебный «stop the world» (тесты/демо): relay не трогает таблицу. */
    public void pauseRelay() {
        paused.set(true);
    }

    /** Снять паузу (тесты/демо). */
    public void resumeRelay() {
        paused.set(false);
    }

    /** true, если relay на паузе. */
    public boolean isPaused() {
        return paused.get();
    }
}
