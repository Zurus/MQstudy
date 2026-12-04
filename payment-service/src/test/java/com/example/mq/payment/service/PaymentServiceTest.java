package com.example.mq.payment.service;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.example.mq.common.OrderCancelledEvent;
import com.example.mq.common.OrderCreatedEvent;
import com.example.mq.common.PaymentRequest;
import com.example.mq.common.PaymentResponse;
import com.example.mq.common.PaymentStatus;
import com.example.mq.common.errors.NonRetryableException;
import com.example.mq.common.errors.TransientException;
import com.example.mq.payment.api.NotFoundException;
import com.example.mq.payment.domain.Payment;
import com.example.mq.payment.domain.ProcessedOrderEvent;
import com.example.mq.payment.persistence.PaymentRepository;
import com.example.mq.payment.persistence.ProcessedOrderEventRepository;
import com.example.mq.payment.simulator.ConsumerFaultSimulator;
import com.example.mq.payment.simulator.PaymentSimulator;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataIntegrityViolationException;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Unit-тесты PaymentService (этап 3, этап 5 — событийный путь, этап 8 — saga):
 * processOrderCreated — обработка БЕЗ публикации (публикует вызывающий:
 * RabbitMQ- или Kafka-listener) — idempotency-skip, transient/non-retryable;
 * handleOrderCancelled — КОМПЕНСИРУЮЩЕЕ действие (возврат: COMPLETED -> REFUNDED);
 * + ручной REST-платёж.
 */
@ExtendWith(MockitoExtension.class)
class PaymentServiceTest {

    @Mock
    private PaymentRepository repository;

    @Mock
    private ProcessedOrderEventRepository processedOrderEvents;

    private PaymentSimulator simulator;
    private ConsumerFaultSimulator faultSimulator;
    private PaymentService service;

    private final UUID orderId = UUID.randomUUID();

    @BeforeEach
    void setUp() {
        simulator = new PaymentSimulator();
        faultSimulator = new ConsumerFaultSimulator();
        service = new PaymentService(repository, simulator, processedOrderEvents,
                faultSimulator, new PaymentMapper());
    }

    private OrderCreatedEvent orderCreated(String amount, String correlationId) {
        return OrderCreatedEvent.forOrder(orderId, "customer-1", new BigDecimal(amount), correlationId);
    }

    // ---------- событийный поток (processOrderCreated, без публикации) ----------

    @Test
    void processOrderCreated_whenGatewayOk_shouldCompleteAndReturnPayment() {
        when(repository.findByOrderId(orderId)).thenReturn(Optional.empty());
        List<PaymentStatus> savedStatuses = new ArrayList<>();
        // фиксируем статус в МОМЕНТ save (Payment — mutable-сущность,
        // captor поймал бы одну и ту же ссылку дважды)
        when(repository.save(any(Payment.class))).thenAnswer(inv -> {
            Payment p = inv.getArgument(0);
            savedStatuses.add(p.getStatus());
            return p;
        });

        Payment result = service.processOrderCreated(orderCreated("100.00", "corr-7"));

        // два save: PENDING (до шлюза) и COMPLETED (после). Этап 6: оба — в
        // одной транзакции с маркером eventId (либо всё закоммитится, либо ничего)
        assertThat(savedStatuses).containsExactly(PaymentStatus.PENDING, PaymentStatus.COMPLETED);
        ArgumentCaptor<Payment> paymentCaptor = ArgumentCaptor.forClass(Payment.class);
        verify(repository, times(2)).save(paymentCaptor.capture());
        Payment payment = paymentCaptor.getValue();
        assertThat(payment.getOrderId()).isEqualTo(orderId);

        // этап 6: маркер eventId тоже сохранён (та же транзакция):
        // сначала вставка (payment_id ещё неизвестен), потом допись payment_id
        verify(processedOrderEvents, times(2)).save(any(ProcessedOrderEvent.class));

        // возвращён COMPLETED платёж — по нему вызывающий (listener)
        // публикует PaymentCompleted
        assertThat(result).isSameAs(payment);
        assertThat(result.getStatus()).isEqualTo(PaymentStatus.COMPLETED);
        assertThat(result.getAmount()).isEqualByComparingTo("100.00");
    }

    @Test
    void processOrderCreated_whenDuplicateCompleted_shouldSkipAndReturnNull() {
        Payment completed = Payment.start(orderId, new BigDecimal("100.00"));
        completed.complete();
        when(repository.findByOrderId(orderId)).thenReturn(Optional.of(completed));

        // redelivery (crash до ack, дубль из retry): платёж уже COMPLETED
        // -> идемпотентный skip: ни save, ни повторный PaymentCompleted
        Payment result = service.processOrderCreated(orderCreated("100.00", "corr-7"));

        assertThat(result).isNull();
        verify(repository, never()).save(any(Payment.class));
    }

    @Test
    void processOrderCreated_whenDuplicateFailed_shouldSkipAndReturnNull() {
        Payment failed = Payment.start(orderId, new BigDecimal("100.00"));
        failed.fail();
        when(repository.findByOrderId(orderId)).thenReturn(Optional.of(failed));

        // платёж уже отклонён шлюзом (NonRetryable) — повторять бессмысленно
        Payment result = service.processOrderCreated(orderCreated("100.00", "corr-7"));

        assertThat(result).isNull();
        verify(repository, never()).save(any(Payment.class));
    }

    @Test
    void processOrderCreated_whenDuplicatePending_shouldReprocessSamePayment() {
        Payment pending = Payment.start(orderId, new BigDecimal("100.00"));
        when(repository.findByOrderId(orderId)).thenReturn(Optional.of(pending));
        when(repository.save(any(Payment.class))).thenAnswer(inv -> inv.getArgument(0));

        // PENDING = предыдущая попытка не завершилась (transient) — пробуем снова,
        // НО тот же платёж (не создаём дубль)
        Payment result = service.processOrderCreated(orderCreated("100.00", "corr-7"));

        ArgumentCaptor<Payment> captor = ArgumentCaptor.forClass(Payment.class);
        verify(repository).save(captor.capture());
        assertThat(captor.getValue().getId()).isEqualTo(pending.getId());
        assertThat(captor.getValue().getStatus()).isEqualTo(PaymentStatus.COMPLETED);
        assertThat(result).isSameAs(pending);
    }

    @Test
    void processOrderCreated_whenGatewayDown_shouldThrowTransient() {
        simulator.gatewayDown();
        when(repository.findByOrderId(orderId)).thenReturn(Optional.empty());
        when(repository.save(any(Payment.class))).thenAnswer(inv -> inv.getArgument(0));

        // шлюз временно недоступен: PENDING был сохранён, но TransientException
        // уходит наверх (listener решит: retry/DLT). Этап 6: вся транзакция
        // (PENDING + маркер) откатывается — в реальной БД ни строки платёжа,
        // ни маркера не остаётся (unit-мок откат не моделирует — это
        // проверяют интеграционные тесты)
        assertThatThrownBy(() -> service.processOrderCreated(orderCreated("100.00", "corr-7")))
                .isInstanceOf(TransientException.class);

        ArgumentCaptor<Payment> captor = ArgumentCaptor.forClass(Payment.class);
        verify(repository).save(captor.capture());
        assertThat(captor.getValue().getStatus()).isEqualTo(PaymentStatus.PENDING);
    }

    @Test
    void processOrderCreated_whenDeclined_shouldFailAndThrowNonRetryable() {
        simulator.declineAll();
        when(repository.findByOrderId(orderId)).thenReturn(Optional.empty());
        List<PaymentStatus> savedStatuses = new ArrayList<>();
        when(repository.save(any(Payment.class))).thenAnswer(inv -> {
            Payment p = inv.getArgument(0);
            savedStatuses.add(p.getStatus());
            return p;
        });

        // шлюз отклонил: платёж FAILED. Этап 6: FAILED + маркер eventId
        // закоммитятся вместе (noRollbackFor = NonRetryableException),
        // а NonRetryableException уходит наверх (listener: сразу DLT)
        assertThatThrownBy(() -> service.processOrderCreated(orderCreated("100.00", "corr-7")))
                .isInstanceOf(NonRetryableException.class);

        // PENDING (до шлюза) -> FAILED (отклонение закоммичено вместе с маркером)
        assertThat(savedStatuses).containsExactly(PaymentStatus.PENDING, PaymentStatus.FAILED);
        verify(repository, times(2)).save(any(Payment.class));
    }

    // ---------- идемпотентность (этап 6: маркер eventId) ----------

    @Test
    void processOrderCreated_duplicateEventId_shouldSkipWithoutTouchingPayments() {
        OrderCreatedEvent event = orderCreated("100.00", "corr-7");
        when(processedOrderEvents.existsByEventId(event.eventId())).thenReturn(true);

        // redelivery того же eventId: ни второго платёжа, ни вызова шлюза
        Payment result = service.processOrderCreated(event);

        assertThat(result).isNull();
        verify(repository, never()).findByOrderId(any());
        verify(repository, never()).save(any(Payment.class));
        verify(processedOrderEvents, never()).save(any(ProcessedOrderEvent.class));
    }

    @Test
    void processOrderCreated_duplicateEventId_shouldLogDuplicate() {
        OrderCreatedEvent event = orderCreated("100.00", "corr-7");
        when(processedOrderEvents.existsByEventId(event.eventId())).thenReturn(true);

        Logger logger = (Logger) LoggerFactory.getLogger(PaymentService.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logger.addAppender(appender);
        try {
            service.processOrderCreated(event);
        } finally {
            logger.detachAppender(appender);
        }

        // дубликат залогирован (требование этапа 6)
        assertThat(appender.list)
                .anySatisfy(e -> assertThat(e.getFormattedMessage()).contains("DUPLICATE OrderCreated"));
    }

    @Test
    void processOrderCreated_concurrentMarkerInsert_uniqueViolation_shouldSkip() {
        OrderCreatedEvent event = orderCreated("100.00", "corr-7");
        when(processedOrderEvents.save(any(ProcessedOrderEvent.class)))
                .thenThrow(new DataIntegrityViolationException(
                        "duplicate key value violates unique constraint \"uq_processed_order_events_event_id\""));

        // параллельная доставка того же eventId «проиграла гонку»
        // на unique(event_id) — без побочных эффектов и без исключения наружу
        Payment result = service.processOrderCreated(event);

        assertThat(result).isNull();
        verify(repository, never()).findByOrderId(any());
        verify(repository, never()).save(any(Payment.class));
    }

    @Test
    void processOrderCreated_concurrentPaymentInsert_uniqueViolation_shouldSkip() {
        OrderCreatedEvent event = orderCreated("100.00", "corr-7");
        when(repository.findByOrderId(orderId)).thenReturn(Optional.empty());
        when(repository.save(any(Payment.class)))
                .thenThrow(new DataIntegrityViolationException(
                        "duplicate key value violates unique constraint on \"order_id\""));

        // новый eventId, но тот же orderId (повторная отправка события
        // производителем): параллельная транзакция уже создала платёж
        // (unique(order_id)) — дубль не создаём
        Payment result = service.processOrderCreated(event);

        assertThat(result).isNull();
    }

    @Test
    void processOrderCreated_faultBeforeMarker_shouldThrowTransientAndOneShotRecovers() {
        OrderCreatedEvent event = orderCreated("100.00", "corr-7");
        faultSimulator.arm(ConsumerFaultSimulator.FaultPoint.BEFORE_MARKER);

        // сбой «между получением события и сохранением маркера»:
        // бизнес-операция не выполнялась вообще, TransientException наверх
        // (listener: in-memory retry)
        assertThatThrownBy(() -> service.processOrderCreated(event))
                .isInstanceOf(TransientException.class);
        verify(repository, never()).findByOrderId(any());
        verify(repository, never()).save(any(Payment.class));

        // one-shot: следующая доставка (новое eventId того же заказа) — штатно
        when(repository.findByOrderId(orderId)).thenReturn(Optional.empty());
        when(repository.save(any(Payment.class))).thenAnswer(inv -> inv.getArgument(0));
        Payment result = service.processOrderCreated(orderCreated("100.00", "corr-7"));
        assertThat(result).isNotNull();
        assertThat(result.getStatus()).isEqualTo(PaymentStatus.COMPLETED);
    }

    @Test
    void processOrderCreated_faultAfterMarker_shouldThrowTransientWithoutBusinessOperation() {
        OrderCreatedEvent event = orderCreated("100.00", "corr-7");
        faultSimulator.arm(ConsumerFaultSimulator.FaultPoint.AFTER_MARKER);

        // сбой «между сохранением маркера и бизнес-операцией»: маркер
        // вставлялся, но не закоммичен (вся транзакция откатывается),
        // бизнес-операция не выполнена — некорректного состояния нет
        assertThatThrownBy(() -> service.processOrderCreated(event))
                .isInstanceOf(TransientException.class);
        verify(processedOrderEvents).save(any(ProcessedOrderEvent.class));
        verify(repository, never()).findByOrderId(any());
        verify(repository, never()).save(any(Payment.class));
    }

    // ---------- ручной REST-платёж (сохранён из этапа 1) ----------

    @Test
    void createPayment_whenGatewayOk_shouldComplete() {
        when(repository.save(any(Payment.class))).thenAnswer(inv -> inv.getArgument(0));

        PaymentResponse response = service.createPayment(
                new PaymentRequest(orderId, new BigDecimal("100.00")));

        assertThat(response.status()).isEqualTo(PaymentStatus.COMPLETED);
        assertThat(response.orderId()).isEqualTo(orderId);
        assertThat(response.amount()).isEqualByComparingTo("100.00");
        assertThat(response.id()).isNotNull();
        assertThat(response.createdAt()).isNotNull();
    }

    @Test
    void createPayment_whenGatewayDown_shouldFailClientMayRetryViaHttp() {
        simulator.gatewayDown();
        when(repository.save(any(Payment.class))).thenAnswer(inv -> inv.getArgument(0));

        // у REST нет retry-очереди: любой сбой -> FAILED в ответе,
        // клиент может просто повторить запрос
        PaymentResponse response = service.createPayment(
                new PaymentRequest(orderId, new BigDecimal("100.00")));

        assertThat(response.status()).isEqualTo(PaymentStatus.FAILED);
    }

    @Test
    void createPayment_whenDeclined_shouldFail() {
        simulator.declineAll();
        when(repository.save(any(Payment.class))).thenAnswer(inv -> inv.getArgument(0));

        PaymentResponse response = service.createPayment(
                new PaymentRequest(orderId, new BigDecimal("100.00")));

        assertThat(response.status()).isEqualTo(PaymentStatus.FAILED);
    }

    @Test
    void getPayment_whenExists_shouldReturn() {
        Payment payment = Payment.start(orderId, new BigDecimal("42.00"));
        payment.complete();
        when(repository.findById(payment.getId())).thenReturn(Optional.of(payment));

        PaymentResponse response = service.getPayment(payment.getId());

        assertThat(response.status()).isEqualTo(PaymentStatus.COMPLETED);
        assertThat(response.orderId()).isEqualTo(orderId);
    }

    @Test
    void getPayment_whenMissing_shouldThrowNotFound() {
        when(repository.findById(any(UUID.class))).thenReturn(Optional.empty());

        assertThatThrownBy(() -> service.getPayment(UUID.randomUUID()))
                .isInstanceOf(NotFoundException.class)
                .hasMessageContaining("Payment not found");
    }

    // ---------- Этап 8 (saga): handleOrderCancelled — компенсация (возврат) ----------

    private OrderCancelledEvent orderCancelled() {
        return OrderCancelledEvent.forOrder(orderId, "corr-saga");
    }

    @Test
    void handleOrderCancelled_whenPaymentCompleted_shouldRefundAndReturnPayment() {
        Payment completed = Payment.start(orderId, new BigDecimal("100.00"));
        completed.complete();
        when(repository.findByOrderId(orderId)).thenReturn(Optional.of(completed));
        when(repository.save(any(Payment.class))).thenAnswer(inv -> inv.getArgument(0));

        Payment refunded = service.handleOrderCancelled(orderCancelled());

        // компенсирующее действие выполнено: COMPLETED -> REFUNDED
        assertThat(refunded).isSameAs(completed);
        assertThat(refunded.getStatus()).isEqualTo(PaymentStatus.REFUNDED);
        // маркер eventId в той же транзакции (защита от второго возврата):
        // вставка + допись payment_id
        verify(processedOrderEvents, times(2)).save(any(ProcessedOrderEvent.class));
    }

    @Test
    void handleOrderCancelled_whenNoPayment_shouldReturnNullWithoutRefund() {
        // отмена ДО оплаты (ручная, этап 4): платежа нет — возвращать нечего
        when(repository.findByOrderId(orderId)).thenReturn(Optional.empty());

        Payment result = service.handleOrderCancelled(orderCancelled());

        assertThat(result).isNull();
        verify(repository, never()).save(any(Payment.class));
    }

    @Test
    void handleOrderCancelled_whenPaymentNotCompleted_shouldSkipWithoutRefund() {
        Payment pending = Payment.start(orderId, new BigDecimal("100.00"));
        // PENDING: платёж ещё не завершен — средств нет, возвращать нечего
        when(repository.findByOrderId(orderId)).thenReturn(Optional.of(pending));

        Payment result = service.handleOrderCancelled(orderCancelled());

        assertThat(result).isNull();
        assertThat(pending.getStatus()).isEqualTo(PaymentStatus.PENDING);
        verify(repository, never()).save(any(Payment.class));
    }

    @Test
    void handleOrderCancelled_duplicateEventId_shouldNotRefundTwice() {
        // дубль OrderCancelled (redelivery Kafka): компенсация уже выполнена
        // первой доставкой — без второго возврата
        OrderCancelledEvent event = orderCancelled();
        when(processedOrderEvents.existsByEventId(event.eventId()))
                .thenReturn(true);

        Payment result = service.handleOrderCancelled(event);

        assertThat(result).isNull();
        verify(repository, never()).findByOrderId(any());
        verify(repository, never()).save(any(Payment.class));
    }

    @Test
    void handleOrderCancelled_faultBeforeMarker_shouldThrowTransientAndCompensationNotLost() {
        Payment completed = Payment.start(orderId, new BigDecimal("100.00"));
        completed.complete();
        faultSimulator.arm(ConsumerFaultSimulator.FaultPoint.REFUND_BEFORE_MARKER);

        // «крах» в начале компенсации: транзакция откатится — ни REFUNDED,
        // ни маркера; listener повторит доставку (bounded retry) и
        // компенсация выполнится с нуля — она НЕ теряется
        assertThatThrownBy(() -> service.handleOrderCancelled(orderCancelled()))
                .isInstanceOf(TransientException.class);
        verify(repository, never()).findByOrderId(any());
        verify(processedOrderEvents, never()).save(any(ProcessedOrderEvent.class));

        // one-shot: повторная доставка (после retry) доводит компенсацию до конца
        when(repository.findByOrderId(orderId)).thenReturn(Optional.of(completed));
        when(repository.save(any(Payment.class))).thenAnswer(inv -> inv.getArgument(0));
        Payment refunded = service.handleOrderCancelled(orderCancelled());

        assertThat(refunded.getStatus()).isEqualTo(PaymentStatus.REFUNDED);
    }

    @Test
    void handleOrderCancelled_faultAfterMarker_shouldThrowTransientWithoutRefund() {
        Payment completed = Payment.start(orderId, new BigDecimal("100.00"));
        completed.complete();
        faultSimulator.arm(ConsumerFaultSimulator.FaultPoint.REFUND_AFTER_MARKER);

        // «крах» после вставки маркера: маркер и refund — в одной транзакции,
        // откат уносит оба; платёж остаётся COMPLETED — повторная доставка
        // выполнит возврат (маркера в БД уже нет)
        assertThatThrownBy(() -> service.handleOrderCancelled(orderCancelled()))
                .isInstanceOf(TransientException.class);
        verify(processedOrderEvents).save(any(ProcessedOrderEvent.class));
        verify(repository, never()).save(any(Payment.class));
        assertThat(completed.getStatus()).isEqualTo(PaymentStatus.COMPLETED);
    }

    // ---------- Этап 8B: конкурентность (concurrent duplicate) ----------

    @Test
    void processOrderCreated_twoConcurrentDuplicates_exactlyOnePayment() throws Exception {
        OrderCreatedEvent event = orderCreated("100.00", "corr-7");
        Map<UUID, ProcessedOrderEvent> markerStore = new ConcurrentHashMap<>();
        Map<UUID, Payment> paymentStore = new ConcurrentHashMap<>();
        List<PaymentStatus> savedStatuses = Collections.synchronizedList(new ArrayList<>());

        when(processedOrderEvents.existsByEventId(event.eventId()))
                .thenAnswer(inv -> markerStore.containsKey(event.eventId()));
        when(processedOrderEvents.save(any(ProcessedOrderEvent.class))).thenAnswer(inv -> {
            ProcessedOrderEvent marker = inv.getArgument(0);
            ProcessedOrderEvent prev = markerStore.putIfAbsent(marker.getEventId(), marker);
            // повторный save того же маркера (допись payment_id) допустим;
            // ЧУЖОЙ маркер с тем же eventId — unique violation
            if (prev != null && prev != marker) {
                throw new DataIntegrityViolationException(
                        "duplicate key value violates unique constraint \"uq_processed_order_events_event_id\"");
            }
            return marker;
        });
        // каждый «консьюмер» видит состояние paymentdb на момент чтения
        when(repository.findByOrderId(orderId))
                .thenAnswer(inv -> Optional.ofNullable(paymentStore.get(orderId)));
        when(repository.save(any(Payment.class))).thenAnswer(inv -> {
            Payment p = inv.getArgument(0);
            savedStatuses.add(p.getStatus());
            Payment prev = paymentStore.putIfAbsent(p.getOrderId(), p);
            if (prev != null && prev != p) {
                throw new DataIntegrityViolationException(
                        "duplicate key value violates unique constraint on \"order_id\"");
            }
            return p;
        });

        Payment[] results = new Payment[2];
        runTwoConsumers(() -> results[0] = service.processOrderCreated(event),
                () -> results[1] = service.processOrderCreated(event));

        // ровно один платёж (COMPLETED), ровно один маркер; шлюз вызван один раз
        // (PENDING -> COMPLETED у одного и того же экземпляра)
        assertThat(paymentStore).hasSize(1);
        assertThat(paymentStore.get(orderId).getStatus()).isEqualTo(PaymentStatus.COMPLETED);
        assertThat(markerStore).hasSize(1);
        assertThat(savedStatuses).containsExactly(PaymentStatus.PENDING, PaymentStatus.COMPLETED);
        int processed = (results[0] != null ? 1 : 0) + (results[1] != null ? 1 : 0);
        assertThat(processed).as("один поток обработал, второй — skip (null)").isEqualTo(1);
    }

    @Test
    void handleOrderCancelled_twoConcurrentDuplicates_exactlyOneRefund() throws Exception {
        OrderCancelledEvent event = orderCancelled();
        Payment completed = Payment.start(orderId, new BigDecimal("100.00"));
        completed.complete();
        Map<UUID, ProcessedOrderEvent> markerStore = new ConcurrentHashMap<>();
        List<PaymentStatus> savedStatuses = Collections.synchronizedList(new ArrayList<>());

        when(processedOrderEvents.existsByEventId(event.eventId()))
                .thenAnswer(inv -> markerStore.containsKey(event.eventId()));
        when(processedOrderEvents.save(any(ProcessedOrderEvent.class))).thenAnswer(inv -> {
            ProcessedOrderEvent marker = inv.getArgument(0);
            ProcessedOrderEvent prev = markerStore.putIfAbsent(marker.getEventId(), marker);
            if (prev != null && prev != marker) {
                throw new DataIntegrityViolationException(
                        "duplicate key value violates unique constraint \"uq_processed_order_events_event_id\"");
            }
            return marker;
        });
        // оба «консьюмера» видят тот же платёж COMPLETED (строка paymentdb)
        when(repository.findByOrderId(orderId)).thenReturn(Optional.of(completed));
        when(repository.save(any(Payment.class))).thenAnswer(inv -> {
            Payment p = inv.getArgument(0);
            savedStatuses.add(p.getStatus());
            return p;
        });

        Payment[] results = new Payment[2];
        runTwoConsumers(() -> results[0] = service.handleOrderCancelled(event),
                () -> results[1] = service.handleOrderCancelled(event));

        // деньги возвращены ровно один раз: COMPLETED -> REFUNDED сделал победитель
        // (второй refund() бросил бы IllegalStateException — он не выполнялся)
        assertThat(completed.getStatus()).isEqualTo(PaymentStatus.REFUNDED);
        assertThat(savedStatuses).containsExactly(PaymentStatus.REFUNDED);
        assertThat(markerStore).hasSize(1);
        int processed = (results[0] != null ? 1 : 0) + (results[1] != null ? 1 : 0);
        assertThat(processed).as("один поток вернул деньги, второй — skip (null)").isEqualTo(1);
    }

    @Test
    void handleOrderCancelled_whenPaymentAlreadyRefunded_shouldNotRefundAgain() {
        Payment refunded = Payment.start(orderId, new BigDecimal("100.00"));
        refunded.complete();
        refunded.refund();
        when(repository.findByOrderId(orderId)).thenReturn(Optional.of(refunded));

        // повторная компенсация с НОВЫМ eventId (например, ручной DLQ-replay
        // OrderCancelled): деньги уже возвращены — guard по статусу платежа
        // останавливает: ни второго REFUNDED, ни сохранения
        Payment result = service.handleOrderCancelled(orderCancelled());

        assertThat(result).isNull();
        assertThat(refunded.getStatus()).isEqualTo(PaymentStatus.REFUNDED);
        verify(repository, never()).save(any(Payment.class));
    }

    /**
     * Запускает две обработки из ДВУХ потоков («два консьюмера»). Любое
     * выбегающее исключение собрано и проваливает тест — «concurrent
     * duplicate не приводит к некорректному состоянию».
     */
    private void runTwoConsumers(ThrowingRunnable a, ThrowingRunnable b) throws Exception {
        List<Throwable> errors = new CopyOnWriteArrayList<>();
        CountDownLatch start = new CountDownLatch(1);
        ExecutorService exec = Executors.newFixedThreadPool(2);
        for (ThrowingRunnable task : List.of(a, b)) {
            exec.submit(() -> {
                try {
                    start.await();
                    task.run();
                } catch (Throwable t) {
                    errors.add(t);
                }
            });
        }
        start.countDown();
        exec.shutdown();
        if (!exec.awaitTermination(30, TimeUnit.SECONDS)) {
            exec.shutdownNow();
            throw new IllegalStateException("consumers did not finish in time");
        }
        assertThat(errors).isEmpty();
    }

    @FunctionalInterface
    private interface ThrowingRunnable {
        void run() throws Exception;
    }
}
