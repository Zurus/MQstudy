package com.example.mq.order.outbox;

import com.example.mq.common.OrderCancelledEvent;
import com.example.mq.common.OrderCreatedEvent;
import com.example.mq.common.OrderPaidEvent;
import com.example.mq.common.errors.EventPublishException;
import com.example.mq.common.errors.TransientException;
import com.example.mq.common.metrics.OutboxMetrics;
import com.example.mq.order.persistence.OutboxEntryRepository;
import com.example.mq.order.simulator.OutboxFaultSimulator;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.data.domain.PageRequest;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.transaction.TransactionStatus;
import org.springframework.transaction.support.TransactionTemplate;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/**
 * Unit-тесты OutboxRelay (этап 7): публикация из outbox в «брокер»
 * (OrderEventSender — mock), подтверждение, retry с backoff, FAILED,
 * порядок батча, pause и учебный сбой AFTER_PUBLISH (репликация).
 *
 * <p>Порт OrderEventSender зомокан — «брокер» — тест проверяет логику
 * relay'я, а не Kafka (Kafka покрыта E2E OutboxIntegrationTest).
 * Этап 13: добавлены unit-тесты transactional-пути (Kafka-транзакция на
 * агрегат, MID_TRANSACTION-сбой → retry всей группы, разные агрегаты —
 * разные транзакции).
 */
@ExtendWith(MockitoExtension.class)
class OutboxRelayTest {

    @Mock
    private OutboxEntryRepository outbox;

    @Mock
    private OrderEventSender sender;

    @Mock
    private KafkaTemplate<String, String> kafka;

    @Mock
    private ObjectProvider<TransactionTemplate> txTemplateProvider;

    @Mock
    private TransactionTemplate kafkaTransactionTemplate;

    private ObjectMapper objectMapper;
    private OutboxProperties properties;
    private OutboxFaultSimulator faults;
    private OutboxMetrics metrics;
    private OutboxRelay relay;

    private final UUID orderId = UUID.randomUUID();
    private final BigDecimal amount = new BigDecimal("150.00");

    @BeforeEach
    void setUp() {
        objectMapper = new ObjectMapper()
                .registerModule(new JavaTimeModule())
                .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
        properties = new OutboxProperties();
        properties.setMaxRetries(3);
        properties.setBackoffBase(Duration.ofSeconds(1));
        properties.setBatchSize(10);
        faults = new OutboxFaultSimulator();
        metrics = new OutboxMetrics(new SimpleMeterRegistry());
        relay = new OutboxRelay(outbox, sender, objectMapper, properties, faults, metrics,
                kafka, txTemplateProvider);
    }

    /** Transactional-режим: «commit» = callback выполняется без сбоев. */
    private void enableTransactionalMode() {
        properties.setTransactional(true);
        lenient().when(txTemplateProvider.getIfAvailable())
                .thenReturn(kafkaTransactionTemplate);
        lenient().doAnswer(invocation -> {
            Consumer<TransactionStatus> callback = invocation.getArgument(0);
            callback.accept(null);
            return null;
        }).when(kafkaTransactionTemplate).executeWithoutResult(any());
    }

    private OutboxEntry pendingOrderCreated(long id) {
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

    private OutboxEntry savedEntry() {
        ArgumentCaptor<OutboxEntry> captor = ArgumentCaptor.forClass(OutboxEntry.class);
        verify(outbox).save(captor.capture());
        return captor.getValue();
    }

    @Test
    void publishableEntry_publishedAndMarkedProcessed() throws Exception {
        OutboxEntry entry = pendingOrderCreated(1L);
        when(outbox.findPublishable(any(Instant.class), any(PageRequest.class)))
                .thenReturn(List.of(entry));
        when(outbox.findById(1L)).thenReturn(Optional.of(entry));

        relay.poll();

        ArgumentCaptor<OrderCreatedEvent> sent = ArgumentCaptor.forClass(OrderCreatedEvent.class);
        verify(sender).send(sent.capture());
        assertThat(sent.getValue().orderId()).isEqualTo(orderId);
        assertThat(sent.getValue().correlationId()).isEqualTo("corr-1");

        OutboxEntry saved = savedEntry();
        assertThat(saved.getStatus()).isEqualTo(OutboxStatus.PROCESSED);
        assertThat(saved.getProcessedAt()).isNotNull();
        assertThat(saved.getNextRetryAt()).isNull();
        assertThat(saved.getRetryCount()).isZero();
    }

    @Test
    void payloadOfTypeOrderPaid_isSentAsOrderPaid() throws Exception {
        OutboxEntry entry = OutboxEntry.forOrder(orderId, OutboxEventType.ORDER_PAID,
                json(OrderPaidEvent.forOrder(orderId, amount, "corr-1")));
        ReflectionTestUtils.setField(entry, "id", 1L);
        when(outbox.findPublishable(any(Instant.class), any(PageRequest.class)))
                .thenReturn(List.of(entry));
        when(outbox.findById(1L)).thenReturn(Optional.of(entry));

        relay.poll();

        ArgumentCaptor<OrderPaidEvent> sent = ArgumentCaptor.forClass(OrderPaidEvent.class);
        verify(sender).send(sent.capture());
        assertThat(sent.getValue().orderId()).isEqualTo(orderId);
    }

    @Test
    void transientPublishFailure_incrementsRetrySchedulesBackoffAndStopsBatch() {
        OutboxEntry first = pendingOrderCreated(1L);
        OutboxEntry second = pendingOrderCreated(2L);
        when(outbox.findPublishable(any(Instant.class), any(PageRequest.class)))
                .thenReturn(List.of(first, second));
        when(outbox.findById(1L)).thenReturn(Optional.of(first));
        doThrow(new EventPublishException("broker down")).when(sender).send(any(OrderCreatedEvent.class));

        relay.poll();

        // первая запись: PENDING, retryCount=1, backoff = base*2^0 = 1s
        OutboxEntry saved = savedEntry();
        assertThat(saved.getStatus()).isEqualTo(OutboxStatus.PENDING);
        assertThat(saved.getRetryCount()).isEqualTo(1);
        Instant now = Instant.now();
        assertThat(saved.getNextRetryAt()).isAfter(now).isBeforeOrEqualTo(now.plusSeconds(2));

        // батч остановлен: более новое событие НЕ опубликовано (порядок)
        verify(sender, times(1)).send(any(OrderCreatedEvent.class));
        verify(outbox, never()).findById(2L);
    }

    @Test
    void secondFailure_backoffDoubles() {
        OutboxEntry entry = pendingOrderCreated(1L);
        ReflectionTestUtils.setField(entry, "retryCount", 1); // уже была одна попытка
        when(outbox.findPublishable(any(Instant.class), any(PageRequest.class)))
                .thenReturn(List.of(entry));
        when(outbox.findById(1L)).thenReturn(Optional.of(entry));
        doThrow(new EventPublishException("broker down")).when(sender).send(any(OrderCreatedEvent.class));

        relay.poll();

        // retryCount=1 -> задержка base*2^1 = 2s
        OutboxEntry saved = savedEntry();
        assertThat(saved.getRetryCount()).isEqualTo(2);
        Instant now = Instant.now();
        assertThat(saved.getNextRetryAt()).isAfter(now.plusMillis(1500));
    }

    @Test
    void retriesExhausted_markFailed() {
        OutboxEntry entry = pendingOrderCreated(1L);
        ReflectionTestUtils.setField(entry, "retryCount", properties.getMaxRetries() - 1);
        when(outbox.findPublishable(any(Instant.class), any(PageRequest.class)))
                .thenReturn(List.of(entry));
        when(outbox.findById(1L)).thenReturn(Optional.of(entry));
        doThrow(new EventPublishException("broker down")).when(sender).send(any(OrderCreatedEvent.class));

        relay.poll();

        // попыток maxRetries -> FAILED (запись остаётся в таблице — сигнал
        // «событие требует внимания»)
        OutboxEntry saved = savedEntry();
        assertThat(saved.getStatus()).isEqualTo(OutboxStatus.FAILED);
        assertThat(saved.getNextRetryAt()).isNull();
    }

    @Test
    void corruptPayload_markFailedWithoutPublishing_batchContinues() {
        OutboxEntry broken = OutboxEntry.forOrder(orderId, OutboxEventType.ORDER_CREATED,
                "это не json");
        ReflectionTestUtils.setField(broken, "id", 1L);
        OutboxEntry good = pendingOrderCreated(2L);
        when(outbox.findPublishable(any(Instant.class), any(PageRequest.class)))
                .thenReturn(List.of(broken, good));
        when(outbox.findById(1L)).thenReturn(Optional.of(broken));
        when(outbox.findById(2L)).thenReturn(Optional.of(good));

        relay.poll();

        // неисправимый payload: FAILED без публикации, батч НЕ застревает
        ArgumentCaptor<OutboxEntry> captor = ArgumentCaptor.forClass(OutboxEntry.class);
        verify(outbox, times(2)).save(captor.capture());
        OutboxEntry firstSaved = captor.getAllValues().get(0);
        assertThat(firstSaved.getStatus()).isEqualTo(OutboxStatus.FAILED);
        assertThat(firstSaved.getId()).isEqualTo(1L);
        // нормальная запись батча опубликована
        verify(sender).send(any(OrderCreatedEvent.class));
    }

    @Test
    void nextRetryInFuture_skipped() {
        OutboxEntry entry = pendingOrderCreated(1L);
        ReflectionTestUtils.setField(entry, "nextRetryAt", Instant.now().plusSeconds(30));
        when(outbox.findPublishable(any(Instant.class), any(PageRequest.class)))
                .thenReturn(List.of(entry));
        when(outbox.findById(1L)).thenReturn(Optional.of(entry));

        relay.poll();

        verify(sender, never()).send(any(OrderCreatedEvent.class));
        verify(outbox, never()).save(any());
    }

    @Test
    void pausedRelay_doesNothing() {
        relay.pauseRelay();
        assertThat(relay.isPaused()).isTrue();

        relay.poll();

        verifyNoInteractions(outbox);
        verifyNoInteractions(sender);

        relay.resumeRelay();
        assertThat(relay.isPaused()).isFalse();
    }

    @Test
    void afterPublishFault_eventRepublished_notMarkedOnFirstPass() {
        OutboxEntry entry = pendingOrderCreated(1L);
        when(outbox.findPublishable(any(Instant.class), any(PageRequest.class)))
                .thenReturn(List.of(entry));
        when(outbox.findById(1L)).thenReturn(Optional.of(entry));
        faults.arm(OutboxFaultSimulator.FaultPoint.AFTER_PUBLISH);

        // 1-й проход: событие УШЛО в «брокер», пометка PROCESSED не
        // закоммичена (краш) — poll() перехватывает сбой и останавливается
        relay.poll();
        verify(sender).send(any(OrderCreatedEvent.class));
        verify(outbox, never()).save(any()); // пометки нет — запись PENDING

        // 2-й проход (relay «перезапущен»): запись опубликуЕТСЯ ЕЩЁ РАЗ
        // (at-least-once) — дубль гасит идемпотентность consumer'а (этап 6)
        relay.poll();
        verify(sender, times(2)).send(any(OrderCreatedEvent.class));
        OutboxEntry saved = savedEntry();
        assertThat(saved.getStatus()).isEqualTo(OutboxStatus.PROCESSED);
    }

    @Test
    void alreadyProcessedEntry_skipped() {
        OutboxEntry entry = pendingOrderCreated(1L);
        entry.markProcessed(Instant.now());
        when(outbox.findPublishable(any(Instant.class), any(PageRequest.class)))
                .thenReturn(List.of(entry));
        when(outbox.findById(1L)).thenReturn(Optional.of(entry));

        relay.poll();

        verify(sender, never()).send(any(OrderCreatedEvent.class));
        verify(outbox, never()).save(any());
    }

    // ==================== Этап 13: transactional outbox (unit) ====================

    private OutboxEntry pendingOrderCancelled(long id) {
        OutboxEntry entry = OutboxEntry.forOrder(orderId, OutboxEventType.ORDER_CANCELLED,
                json(OrderCancelledEvent.forOrder(orderId, "corr-1")));
        ReflectionTestUtils.setField(entry, "id", id);
        return entry;
    }

    @Test
    void transactional_twoEventsOneAggregate_oneTransactionAllMarked() {
        enableTransactionalMode();
        OutboxEntry first = pendingOrderCreated(1L);
        OutboxEntry second = pendingOrderCancelled(2L);
        when(outbox.findPublishable(any(Instant.class), any(PageRequest.class)))
                .thenReturn(List.of(first, second));
        when(sender.toRecord(any())).thenReturn(
                new ProducerRecord<>("orders.events", orderId.toString(), "envelope"));

        relay.poll();

        // обе записи отправлены ВНУТРИ одной транзакции (один callback)
        verify(kafkaTransactionTemplate, times(1)).executeWithoutResult(any());
        verify(kafka, times(2)).send(any(ProducerRecord.class));
        // обе помечены PROCESSED
        ArgumentCaptor<OutboxEntry> captor = ArgumentCaptor.forClass(OutboxEntry.class);
        verify(outbox, times(2)).save(captor.capture());
        assertThat(captor.getAllValues())
                .allSatisfy(e -> assertThat(e.getStatus()).isEqualTo(OutboxStatus.PROCESSED));
        // блокирующий send НЕ использовался (transactional-путь)
        verify(sender, never()).send(any(OrderCreatedEvent.class));
    }

    @Test
    void transactional_midTransactionFault_groupNotMarked_retryScheduled() {
        enableTransactionalMode();
        // «abort»: callback упал (MID_TRANSACTION сработал внутри) —
        // executeWithoutResult пробрасывает сбой наружу
        faults.arm(OutboxFaultSimulator.FaultPoint.MID_TRANSACTION);
        OutboxEntry first = pendingOrderCreated(1L);
        OutboxEntry second = pendingOrderCancelled(2L);
        when(outbox.findPublishable(any(Instant.class), any(PageRequest.class)))
                .thenReturn(List.of(first, second));
        when(sender.toRecord(any())).thenReturn(
                new ProducerRecord<>("orders.events", orderId.toString(), "envelope"));

        relay.poll();

        // НИ ОДНА запись не помечена PROCESSED (транзакция откатилась),
        // обе — PENDING с retryCount=1 (группа повторится целиком)
        ArgumentCaptor<OutboxEntry> captor = ArgumentCaptor.forClass(OutboxEntry.class);
        verify(outbox, times(2)).save(captor.capture());
        assertThat(captor.getAllValues())
                .allSatisfy(e -> {
                    assertThat(e.getStatus()).isEqualTo(OutboxStatus.PENDING);
                    assertThat(e.getRetryCount()).isEqualTo(1);
                    assertThat(e.getNextRetryAt()).isAfter(Instant.now());
                });
    }

    @Test
    void transactional_twoAggregates_twoSeparateTransactions() {
        enableTransactionalMode();
        OutboxEntry first = pendingOrderCreated(1L);
        UUID otherOrderId = UUID.randomUUID();
        OutboxEntry other = OutboxEntry.forOrder(otherOrderId, OutboxEventType.ORDER_CREATED,
                json(OrderCreatedEvent.forOrder(otherOrderId, "customer-2", amount, "corr-2")));
        ReflectionTestUtils.setField(other, "id", 2L);
        when(outbox.findPublishable(any(Instant.class), any(PageRequest.class)))
                .thenReturn(List.of(first, other));
        when(sender.toRecord(any())).thenReturn(
                new ProducerRecord<>("orders.events", "key", "envelope"));

        relay.poll();

        // разные агрегаты — разные транзакции (сбой в одном заказе не
        // блокирует события других)
        verify(kafkaTransactionTemplate, times(2)).executeWithoutResult(any());
        verify(kafka, times(2)).send(any(ProducerRecord.class));
    }
}
