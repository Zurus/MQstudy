package com.example.mq.payment.service;

import com.example.mq.common.OrderCreatedEvent;
import com.example.mq.common.PaymentRequest;
import com.example.mq.common.PaymentResponse;
import com.example.mq.common.PaymentStatus;
import com.example.mq.common.errors.NonRetryableException;
import com.example.mq.common.errors.TransientException;
import com.example.mq.payment.api.NotFoundException;
import com.example.mq.payment.domain.Payment;
import com.example.mq.payment.persistence.PaymentRepository;
import com.example.mq.payment.simulator.PaymentSimulator;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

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

    private PaymentSimulator simulator;
    private PaymentService service;

    private final UUID orderId = UUID.randomUUID();

    @BeforeEach
    void setUp() {
        simulator = new PaymentSimulator();
        service = new PaymentService(repository, simulator, new PaymentMapper());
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

        // два save: PENDING (до шлюза, закоммичен — retry найдёт) и COMPLETED (после)
        assertThat(savedStatuses).containsExactly(PaymentStatus.PENDING, PaymentStatus.COMPLETED);
        ArgumentCaptor<Payment> paymentCaptor = ArgumentCaptor.forClass(Payment.class);
        verify(repository, times(2)).save(paymentCaptor.capture());
        Payment payment = paymentCaptor.getValue();
        assertThat(payment.getOrderId()).isEqualTo(orderId);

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
    void processOrderCreated_whenGatewayDown_shouldKeepPendingAndThrowTransient() {
        simulator.gatewayDown();
        when(repository.findByOrderId(orderId)).thenReturn(Optional.empty());
        when(repository.save(any(Payment.class))).thenAnswer(inv -> inv.getArgument(0));

        // шлюз временно недоступен: платёж остаётся PENDING,
        // TransientException уходит наверх (listener решит: retry/DLQ)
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

        // шлюз отклонил: платёж FAILED (закоммичено), NonRetryableException наверх
        // (listener направит сообщение сразу в DLQ/DLT)
        assertThatThrownBy(() -> service.processOrderCreated(orderCreated("100.00", "corr-7")))
                .isInstanceOf(NonRetryableException.class);

        // PENDING (до шлюза) -> FAILED (отклонение закоммичено)
        assertThat(savedStatuses).containsExactly(PaymentStatus.PENDING, PaymentStatus.FAILED);
        verify(repository, times(2)).save(any(Payment.class));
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
