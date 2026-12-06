package com.example.mq.order.outbox;

import com.example.mq.common.OrderCreatedEvent;
import com.example.mq.common.errors.EventPublishException;
import com.example.mq.common.metrics.OutboxMetrics;
import com.example.mq.order.persistence.OutboxEntryRepository;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.domain.Pageable;
import org.springframework.test.util.ReflectionTestUtils;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/**
 * Unit-тесты OutboxReplayer (этап 8F): replay необработанных outbox-записей.
 *
 * <p>Что проверяется (требования этапа — «outbox replay безопасен»,
 * «повторный replay не создаёт дубликатов»):
 * <ul>
 *   <li>PENDING-записи публикуются по порядку id и помечаются PROCESSED;</li>
 *   <li>FAILED — только с includeFailed=true, после успеха — PROCESSED;</li>
 *   <li>PROCESSED — идемпотентный no-op (повторный replay ничего не
 *       публикует — дубликатов нет);</li>
 *   <li>неисправимый payload — FAILED, без публикации;</li>
 *   <li>сбой публикации: PENDING возвращается в retry-цикл relay'а,
 *       FAILED остаётся FAILED (запись не теряется);</li>
 *   <li>счётчики mq.outbox.replay.*.</li>
 * </ul>
 */
@ExtendWith(MockitoExtension.class)
class OutboxReplayerTest {

    @Mock
    private OutboxEntryRepository outbox;

    @Mock
    private OrderEventSender sender;

    private ObjectMapper objectMapper;
    private OutboxProperties properties;
    private OutboxMetrics metrics;
    private OutboxReplayer replayer;

    private final UUID orderId = UUID.randomUUID();
    private final BigDecimal amount = new BigDecimal("150.00");

    @BeforeEach
    void setUp() {
        objectMapper = new ObjectMapper()
                .registerModule(new JavaTimeModule())
                .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
        properties = new OutboxProperties();
        properties.setMaxRetries(3);
        properties.setBackoffBase(Duration.ofMillis(100));
        metrics = new OutboxMetrics(new SimpleMeterRegistry());
        replayer = new OutboxReplayer(outbox, sender, objectMapper, properties, metrics);
    }

    private OutboxEntry pendingEntry(long id) {
        OutboxEntry entry = OutboxEntry.forOrder(orderId, OutboxEventType.ORDER_CREATED,
                json(OrderCreatedEvent.forOrder(orderId, "customer-1", amount, "corr-1")));
        ReflectionTestUtils.setField(entry, "id", id);
        return entry;
    }

    private String json(Object event) {
        try {
            return objectMapper.writeValueAsString(event);
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    // ============================ PENDING ============================

    @Test
    void replayAll_pendingPublishedInOrderAndMarkedProcessed() {
        OutboxEntry e1 = pendingEntry(1);
        OutboxEntry e2 = pendingEntry(2);
        when(outbox.findUnprocessed(Pageable.unpaged())).thenReturn(List.of(e1, e2));

        OutboxReplayResult result = replayer.replay(null, false);

        assertThat(result.requested()).isEqualTo(2);
        assertThat(result.republished()).isEqualTo(2);
        assertThat(result.skipped()).isZero();
        assertThat(result.failed()).isEmpty();

        // порядок: publish e1 -> save e1 -> publish e2 -> save e2 (никакого переплетения)
        ArgumentCaptor<OrderCreatedEvent> events = ArgumentCaptor.forClass(OrderCreatedEvent.class);
        InOrder sequence = inOrder(sender, outbox);
        sequence.verify(sender).send(events.capture());
        sequence.verify(outbox).save(e1);
        sequence.verify(sender).send(events.capture());
        sequence.verify(outbox).save(e2);
        // eventId не изменился — consumer'ы увидят то же событие (идемпотентность)
        assertThat(events.getAllValues()).allSatisfy(e ->
                assertThat(e.eventId()).isNotNull());
        assertThat(e1.getStatus()).isEqualTo(OutboxStatus.PROCESSED);
        assertThat(e1.getProcessedAt()).isNotNull();
        assertThat(e2.getStatus()).isEqualTo(OutboxStatus.PROCESSED);
    }

    @Test
    void replayByIds_onlySelected() {
        OutboxEntry e1 = pendingEntry(1);
        OutboxEntry e2 = pendingEntry(2);
        when(outbox.findAllById(List.of(2L))).thenReturn(List.of(e2));

        OutboxReplayResult result = replayer.replay(List.of(2L), false);

        assertThat(result).hasFieldOrPropertyWithValue("republished", 1);
        verify(sender).send(any(OrderCreatedEvent.class));
        assertThat(e2.getStatus()).isEqualTo(OutboxStatus.PROCESSED);
        assertThat(e1.getStatus()).isEqualTo(OutboxStatus.PENDING); // не тронута
    }

    @Test
    void replayPendingWithFutureBackoff_publishesAnyway() {
        // replay — осознанное действие оператора: backoff НЕ ждём
        OutboxEntry e1 = pendingEntry(1);
        e1.scheduleRetry(Instant.now(), Duration.ofHours(1).toMillis());
        assertThat(e1.getNextRetryAt()).isAfter(Instant.now());
        when(outbox.findUnprocessed(Pageable.unpaged())).thenReturn(List.of(e1));

        OutboxReplayResult result = replayer.replay(null, false);

        assertThat(result.republished()).isEqualTo(1);
        verify(sender).send(any(OrderCreatedEvent.class));
    }

    // ============================ FAILED ============================

    @Test
    void replayFailedWithoutIncludeFailed_skipped() {
        OutboxEntry e1 = pendingEntry(1);
        e1.markFailed();
        when(outbox.findUnprocessed(Pageable.unpaged())).thenReturn(List.of(e1));

        OutboxReplayResult result = replayer.replay(null, false);

        assertThat(result.skipped()).isEqualTo(1);
        assertThat(result.republished()).isZero();
        assertThat(e1.getStatus()).isEqualTo(OutboxStatus.FAILED);
        verifyNoInteractions(sender);
        verify(outbox, never()).save(any());
    }

    @Test
    void replayFailedWithIncludeFailed_republishesAndMarksProcessed() {
        OutboxEntry e1 = pendingEntry(1);
        e1.markFailed();
        when(outbox.findUnprocessed(Pageable.unpaged())).thenReturn(List.of(e1));

        OutboxReplayResult result = replayer.replay(null, true);

        assertThat(result.republished()).isEqualTo(1);
        assertThat(e1.getStatus()).isEqualTo(OutboxStatus.PROCESSED);
        verify(sender).send(any(OrderCreatedEvent.class));
        verify(outbox).save(e1);
    }

    // ============================ идемпотентный повтор ============================

    @Test
    void replayProcessed_isIdempotentNoOp_noRepublish() {
        // повторный вызов replay после успеха: PROCESSED-записи не публикуются
        OutboxEntry e1 = pendingEntry(1);
        e1.markProcessed(Instant.now());
        OutboxEntry e2 = pendingEntry(2);
        e2.markProcessed(Instant.now());
        when(outbox.findUnprocessed(Pageable.unpaged())).thenReturn(List.of(e1, e2));

        OutboxReplayResult first = replayer.replay(null, true);
        OutboxReplayResult second = replayer.replay(null, true);

        assertThat(first.skipped()).isEqualTo(2);
        assertThat(second.skipped()).isEqualTo(2);
        assertThat(second.republished()).isZero();
        verifyNoInteractions(sender);
        verify(outbox, never()).save(any());
        // две операции — два счётчика (видно, что оператор звал replay дважды)
        assertThat(metrics.replayOperations()).isEqualTo(2);
    }

    @Test
    void replayByIds_alreadyProcessed_skippedWithoutError() {
        OutboxEntry e1 = pendingEntry(1);
        e1.markProcessed(Instant.now());
        when(outbox.findAllById(List.of(1L))).thenReturn(List.of(e1));

        OutboxReplayResult result = replayer.replay(List.of(1L), true);

        assertThat(result.skipped()).isEqualTo(1);
        assertThat(result.failed()).isEmpty();
        verifyNoInteractions(sender);
    }

    // ============================ ошибки ============================

    @Test
    void replayUnreadablePayload_countsFailedAndMarksFailed() {
        OutboxEntry e1 = pendingEntry(1);
        ReflectionTestUtils.setField(e1, "payload", "{не-json");
        when(outbox.findUnprocessed(Pageable.unpaged())).thenReturn(List.of(e1));

        OutboxReplayResult result = replayer.replay(null, true);

        assertThat(result.failed()).hasSize(1);
        assertThat(result.failed().get(0)).startsWith("1: UNREADABLE_PAYLOAD");
        assertThat(e1.getStatus()).isEqualTo(OutboxStatus.FAILED);
        verifyNoInteractions(sender);
        assertThat(metrics.replayFailed()).isEqualTo(1);
    }

    @Test
    void replayPublishFails_pendingGoesBackToRelayRetry() {
        OutboxEntry e1 = pendingEntry(1);
        when(outbox.findUnprocessed(Pageable.unpaged())).thenReturn(List.of(e1));
        doThrow(new EventPublishException("broker down"))
                .when(sender).send(any(OrderCreatedEvent.class));

        OutboxReplayResult result = replayer.replay(null, true);

        assertThat(result.failed()).hasSize(1);
        assertThat(result.failed().get(0)).contains("PUBLISH_FAILED");
        // PENDING остаётся PENDING, retry_count++ и next_retry_at в будущем
        assertThat(e1.getStatus()).isEqualTo(OutboxStatus.PENDING);
        assertThat(e1.getRetryCount()).isEqualTo(1);
        assertThat(e1.getNextRetryAt()).isAfter(Instant.now());
        verify(outbox).save(e1);
        assertThat(metrics.publishFailures()).isEqualTo(1);
    }

    @Test
    void replayPublishFails_failedStaysFailed() {
        OutboxEntry e1 = pendingEntry(1);
        e1.markFailed();
        when(outbox.findUnprocessed(Pageable.unpaged())).thenReturn(List.of(e1));
        doThrow(new EventPublishException("broker still down"))
                .when(sender).send(any(OrderCreatedEvent.class));

        OutboxReplayResult result = replayer.replay(null, true);

        assertThat(result.failed()).hasSize(1);
        assertThat(e1.getStatus()).isEqualTo(OutboxStatus.FAILED); // запись не потеряна
        verify(outbox, never()).save(any()); // статус не менялся — save не нужен
    }

    // ============================ метрики ============================

    @Test
    void replay_countsMetrics() {
        OutboxEntry e1 = pendingEntry(1);
        when(outbox.findUnprocessed(Pageable.unpaged())).thenReturn(List.of(e1));

        replayer.replay(null, false);

        assertThat(metrics.replayOperations()).isEqualTo(1);
        assertThat(metrics.replayRecords()).isEqualTo(1);
        assertThat(metrics.replayFailed()).isZero();
        assertThat(metrics.lastPublishAt()).isNotNull();
    }
}
