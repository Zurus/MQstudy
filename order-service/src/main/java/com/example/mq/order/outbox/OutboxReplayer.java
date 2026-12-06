package com.example.mq.order.outbox;

import com.example.mq.common.OrderCancelledEvent;
import com.example.mq.common.OrderConfirmedEvent;
import com.example.mq.common.OrderCreatedEvent;
import com.example.mq.common.OrderFailedEvent;
import com.example.mq.common.OrderPaidEvent;
import com.example.mq.common.errors.EventPublishException;
import com.example.mq.common.metrics.OutboxMetrics;
import com.example.mq.order.persistence.OutboxEntryRepository;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.domain.Pageable;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;

/**
 * Этап 8F (recovery): replay НЕОБРАБОТАННЫХ outbox-записей — инструмент
 * оператора для сценария «брокер лежал долго / запись FAILED / relay
 * не успел».
 *
 * <p><b>Что replay'ится</b> (в порядке id — хронология сохраняется):
 * <ul>
 *   <li>PENDING — ВСЕГДА, включая те, у которых next_retry_at ещё в
 *       будущем (replay — осознанное действие оператора «публикуй СЕЙЧАС»,
 *       backoff не ждём; обычный relay при этом продолжает работать по
 *       своему расписанию);</li>
 *   <li>FAILED — ТОЛЬКО с явным {@code includeFailed=true}: FAILED — это
 *       «требует внимания» (payload может быть неисправим), поэтому
 *       оператор подтверждает выбор явно. После успешной републикации
 *       запись помечается PROCESSED (retry_count остаётся — история).</li>
 * </ul>
 *
 * <p><b>Почему replay безопасен (идемпотентный replay, требование этапа):</b>
 * eventId в payload НЕ меняется при reпубликации, и все consumer'ы
 * идемпотентны по eventId (этапы 6/8B: маркер + бизнес-ключ +
 * unique-ограничение + статусные guard'ы). Поэтому:
 * <ul>
 *   <li>запись, которая успела обработаться ранее (редкое окно: publish
 *       прошёл, но PROCESSED не закоммитил) -> повторный no-op;</li>
 *   <li>повторный вызов replay после успеха -> PROCESSED-записи
 *       пропущены (SKIPPED), новых публикаций нет;</li>
 *   <li>гонка «relay и replayer одновременно выбрали одну PENDING» ->
 *       событие может уйти в топик дважды (at-least-once, та же гарантия,
 *       что у relay, этап 7) — дубль гасит идемпотентность consumer'а.
 *       Бизнес-эффект остаётся ровно одним.</li>
 * </ul>
 *
 * <p>Неуспех публикации: PENDING-запись возвращается в retry-цикл relay'а
 * (scheduleRetry — backoff), FAILED остаётся FAILED. Запись НОГДА не
 * удаляется и не «теряется» — она остаётся в таблице со статусом и
 * причиной в логе/ответе replay'а.
 *
 * <p>Работает только в Kafka-режиме: бён создаётся в KafkaConfig
 * (order-service) при {@code app.kafka.enabled=true}.
 */
public class OutboxReplayer {

    private static final Logger log = LoggerFactory.getLogger(OutboxReplayer.class);

    /** Префикс причины в {@link #publishOne}: запись пропущена сознательно. */
    static final String SKIPPED_PREFIX = "SKIPPED:";

    private final OutboxEntryRepository outbox;
    private final OrderEventSender sender;
    private final ObjectMapper objectMapper;
    private final OutboxProperties properties;
    private final OutboxMetrics metrics;

    public OutboxReplayer(OutboxEntryRepository outbox,
                          OrderEventSender sender,
                          ObjectMapper objectMapper,
                          OutboxProperties properties,
                          OutboxMetrics metrics) {
        this.outbox = outbox;
        this.sender = sender;
        this.objectMapper = objectMapper;
        this.properties = properties;
        this.metrics = metrics;
    }

    /**
     * Replay необработанных записей.
     *
     * @param ids           конкретные id записей (null/пусто — ВСЕ
     *                      необработанные: PENDING + FAILED, до всех строк)
     * @param includeFailed учитывать ли FAILED-записи (см. класс-джавадок)
     * @return результат операции (requested/republished/skipped/failed)
     */
    public OutboxReplayResult replay(Collection<Long> ids, boolean includeFailed) {
        metrics.recordReplayOperation();
        List<OutboxEntry> candidates = (ids == null || ids.isEmpty())
                ? outbox.findUnprocessed(Pageable.unpaged())
                : outbox.findAllById(ids).stream()
                        .sorted(Comparator.comparing(OutboxEntry::getId))
                        .toList();

        int republished = 0;
        int skipped = 0;
        List<String> failed = new ArrayList<>();
        for (OutboxEntry entry : candidates) {
            String error = publishOne(entry, includeFailed);
            if (error == null) {
                republished++;
                metrics.recordReplayRecord();
            } else if (error.startsWith(SKIPPED_PREFIX)) {
                skipped++;
                log.info("Outbox replay: record id={} skipped: {}", entry.getId(),
                        error.substring(SKIPPED_PREFIX.length()));
            } else {
                failed.add(entry.getId() + ": " + error);
                metrics.recordReplayFailure();
            }
        }
        log.info("Outbox replay: requested={}, republished={}, skipped={}, failed={}",
                candidates.size(), republished, skipped, failed.size());
        return new OutboxReplayResult(candidates.size(), republished, skipped, failed);
    }

    /**
     * Опубликовать одну запись (идемпотентно).
     *
     * @return null — опубликовано и помечено PROCESSED;
     *         {@code SKIPPED:...} — пропущено сознательно (не ошибка);
     *         другая строка — причина неудачи (запись не потеряна).
     */
    private String publishOne(OutboxEntry entry, boolean includeFailed) {
        if (entry.getStatus() == OutboxStatus.PROCESSED) {
            return SKIPPED_PREFIX + "already PROCESSED (idempotent no-op)";
        }
        if (entry.getStatus() == OutboxStatus.FAILED && !includeFailed) {
            return SKIPPED_PREFIX + "FAILED requires explicit includeFailed=true";
        }

        Object event;
        try {
            event = objectMapper.readValue(entry.getPayload(), entry.getEventType().getEventClass());
        } catch (Exception e) {
            // payload не читается — ретраями и replay'ем не чинится (как в relay,
            // этап 7): фиксируем FAILED, запись остаётся для ручной правки.
            if (entry.getStatus() != OutboxStatus.FAILED) {
                entry.markFailed();
                outbox.save(entry);
            }
            log.error("Outbox replay: record id={} (event={}) has unreadable payload: {}",
                    entry.getId(), entry.getEventType(), e.getMessage());
            return "UNREADABLE_PAYLOAD: " + e.getMessage();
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
            metrics.recordPublishFailure();
            if (entry.getStatus() == OutboxStatus.PENDING) {
                // возвращаем в retry-цикл relay'а (backoff) — replayer
                // не преследует запись, у которой брокер не подтверждает
                long backoff = properties.backoffMillis(entry.getRetryCount());
                entry.scheduleRetry(Instant.now(), backoff);
                outbox.save(entry);
                log.warn("Outbox replay: record id={} publish failed, back to relay retry "
                        + "in {} ms: {}", entry.getId(), backoff, e.getMessage());
            } else {
                // FAILED остаётся FAILED (оператор увидит повторный сбой
                // в ответе replay'а и метрике mq.outbox.replay.failed)
                log.warn("Outbox replay: record id={} (FAILED) publish failed again: {}",
                        entry.getId(), e.getMessage());
            }
            return "PUBLISH_FAILED: " + e.getMessage();
        }

        // брокер подтвердил — пометка в СВОЕЙ транзакции (как у relay)
        entry.markProcessed(Instant.now());
        outbox.save(entry);
        metrics.recordPublishSuccess();
        log.info("Outbox replay: record id={} (event={}, aggregate={}) republished "
                        + "and marked PROCESSED",
                entry.getId(), entry.getEventType(), entry.getAggregateId());
        return null;
    }
}
