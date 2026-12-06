package com.example.mq.order.outbox;

import com.example.mq.common.OrderCancelledEvent;
import com.example.mq.common.OrderConfirmedEvent;
import com.example.mq.common.OrderCreatedEvent;
import com.example.mq.common.OrderFailedEvent;
import com.example.mq.common.OrderPaidEvent;
import com.example.mq.common.errors.EventPublishException;
import com.example.mq.common.errors.TransientException;
import com.example.mq.common.metrics.OutboxMetrics;
import com.example.mq.order.persistence.OutboxEntryRepository;
import com.example.mq.order.simulator.OutboxFaultSimulator;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.data.domain.PageRequest;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Этап 7 (transactional outbox): relay — единственный, кто ходит от
 * order-service в Kafka.
 *
 * <p>Цикл: каждые {@code app.outbox.poll-interval} выбрать PENDING-записи
 * (по id, хронология; next_retry_at учтён) и по одной:
 * <ol>
 *   <li>десериализовать payload в событие (неудача — payload неисправим:
 *       FAILED, батч продолжаем);</li>
 *   <li>опубликовать в топик (key = aggregateId) С ОЖИДАНИЕМ ПОДТВЕРЖДЕНИЯ
 *       (acks=all, stage 3): без подтверждения — не помечаем;</li>
 *   <li>успех — markProcessed + commit (отдельная транзакция, НЕ бизнес-
 *       транзакция);</li>
 *   <li>сбой — retryCount++ + backoff (base * 2^attempt) + commit;
 *       после max-retries — FAILED (запись остаётся для инспекции);</li>
 *   <li>transient-сбой публикацией останавливает батч (порядок событий
 *       одного заказа не нарушается: более новые события ждают).</li>
 * </ol>
 *
 * <p><b>Гарантия — at-least-once:</b> окно «брокер подтвердил, а
 * markProcessed не закоммитил (крах/сбой)» остаётся — запись опубликуется
 * ещё раз. Дубли гасит идемпотентность consumer'а по eventId (этап 6).
 * exactly-once на уровне доставки недостижимо; не требуется.
 *
 * <p>Работает только в Kafka-режиме (в RabbitMQ-режиме события публикует
 * publisher этапа 3 — см. README «Этап 7», «Что не покрыто»).
 */
@Component
@ConditionalOnProperty(prefix = "app.kafka", name = "enabled", havingValue = "true")
public class OutboxRelay {

    private static final Logger log = LoggerFactory.getLogger(OutboxRelay.class);

    private final OutboxEntryRepository outbox;
    private final OrderEventSender sender;
    private final ObjectMapper objectMapper;
    private final OutboxProperties properties;
    private final OutboxFaultSimulator faultSimulator;
    private final OutboxMetrics metrics;

    /** Учебный «stop the world» (тесты/демо): relay не трогает таблицу. */
    private final AtomicBoolean paused = new AtomicBoolean(false);

    public OutboxRelay(OutboxEntryRepository outbox,
                       OrderEventSender sender,
                       ObjectMapper objectMapper,
                       OutboxProperties properties,
                       OutboxFaultSimulator faultSimulator,
                       OutboxMetrics metrics) {
        this.outbox = outbox;
        this.sender = sender;
        this.objectMapper = objectMapper;
        this.properties = properties;
        this.faultSimulator = faultSimulator;
        this.metrics = metrics;
    }

    @Scheduled(fixedDelayString = "${app.outbox.poll-interval:500ms}")
    public void poll() {
        if (paused.get()) {
            return;
        }
        List<OutboxEntry> batch = outbox.findPublishable(
                Instant.now(), PageRequest.of(0, properties.getBatchSize()));
        for (OutboxEntry entry : batch) {
            boolean continueBatch;
            try {
                continueBatch = processOne(entry.getId());
            } catch (TransientException e) {
                // учебный сбой AFTER_PUBLISH: событие в топике уже УШЛО,
                // пометка PROCESSED не закоммичена — как после реального
                // краха. Запись остаётся PENDING: relay «переживёт»
                // и опубликует её ещё раз (at-least-once).
                log.warn("Outbox relay interrupted (simulated crash) at record id={}: {}",
                        entry.getId(), e.getMessage());
                continueBatch = false;
            }
            if (!continueBatch) {
                break;
            }
        }
    }

    public void pauseRelay() {
        paused.set(true);
        log.warn("Outbox relay PAUSED (events accumulate in the table)");
    }

    public void resumeRelay() {
        paused.set(false);
        log.info("Outbox relay resumed");
    }

    public boolean isPaused() {
        return paused.get();
    }

    /**
     * Опубликовать одну запись.
     *
     * @return true — можно переходить к следующей записи батча;
     *         false — transient-сбой, батч останавливается.
     * @throws TransientException учебный сбой AFTER_PUBLISH (см. poll()).
     */
    boolean processOne(Long id) {
        OutboxEntry entry = outbox.findById(id).orElse(null);
        if (entry == null || entry.getStatus() != OutboxStatus.PENDING) {
            return true;
        }
        if (entry.getNextRetryAt() != null && entry.getNextRetryAt().isAfter(Instant.now())) {
            return true; // ещё отсидеть backoff
        }

        Object event;
        try {
            event = objectMapper.readValue(entry.getPayload(), entry.getEventType().getEventClass());
        } catch (Exception e) {
            // payload не читается — ретраями не чинится. Явный FAILED,
            // чтобы его заметили (и чтобы relay не застревал на нём).
            entry.markFailed();
            outbox.save(entry);
            log.error("Outbox record id={} (event={}) marked FAILED: unreadable payload: {}",
                    id, entry.getEventType(), e.getMessage());
            return true;
        }

        try {
            switch (entry.getEventType()) {
                case ORDER_CREATED -> sender.send((OrderCreatedEvent) event);
                case ORDER_PAID -> sender.send((OrderPaidEvent) event);
                case ORDER_CANCELLED -> sender.send((OrderCancelledEvent) event);
                case ORDER_FAILED -> sender.send((OrderFailedEvent) event);
                case ORDER_CONFIRMED -> sender.send((OrderConfirmedEvent) event);
            }
        } catch (EventPublishException | org.apache.kafka.common.KafkaException e) {
            // брокер НЕ подтвердил — событие ещё не «ушло»; повторяем.
            metrics.recordPublishFailure();
            if (entry.getRetryCount() + 1 >= properties.getMaxRetries()) {
                entry.markFailed();
                outbox.save(entry);
                log.error("Outbox record id={} (event={}, aggregate={}) marked FAILED "
                                + "after {} attempts: {}",
                        id, entry.getEventType(), entry.getAggregateId(),
                        entry.getRetryCount() + 1, e.getMessage());
            } else {
                long backoff = properties.backoffMillis(entry.getRetryCount());
                entry.scheduleRetry(Instant.now(), backoff);
                outbox.save(entry);
                log.warn("Outbox record id={} (event={}) publish attempt {} failed, "
                                + "retry in {} ms: {}",
                        id, entry.getEventType(), entry.getRetryCount() + 1,
                        backoff, e.getMessage());
            }
            return false;
        }

        // брокер подтвердил. Дальше — учебное окно «до пометки»:
        // сбой здесь = событие в топике, а запись ещё PENDING → репикация.
        faultSimulator.trip(OutboxFaultSimulator.FaultPoint.AFTER_PUBLISH);

        entry.markProcessed(Instant.now());
        outbox.save(entry);
        metrics.recordPublishSuccess();
        log.info("Outbox record id={} (event={}, aggregate={}) published and marked PROCESSED",
                id, entry.getEventType(), entry.getAggregateId());
        return true;
    }
}
