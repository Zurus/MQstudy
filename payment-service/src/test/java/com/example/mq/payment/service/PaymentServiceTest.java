package com.example.mq.payment.service;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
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
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Unit-тесты PaymentService (этап 3, этап 5 — событийный путь):
 * processOrderCreated — обработка БЕЗ публикации (публикует вызывающий:
 * RabbitMQ- или Kafka-listener) — idempotency-skip, transient/non-retryable,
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
}
