package com.example.mq.payment.service;

import com.example.mq.common.OrderCancelledEvent;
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
 * Unit-тесты базовой state machine PaymentService (ветка learn, P5):
 * PENDING -> COMPLETED / FAILED; REST-платёж.
 *
 * <p>ЗАГЛУШКА (ветка learn, P5): идемпотентность по eventId (маркеры
 * processed_order_events, задача 15), fault-симуляции и saga-компенсация
 * (handleOrderCancelled, задача 20) вырезаны — тесты их покрывавшие
 * удалены (поведение вернётся задачами 15/20, тесты задач — в модуле
 * tasks, P7+).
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

        // два save: PENDING (до шлюза) и COMPLETED (после)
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

        // платёж уже COMPLETED -> skip по бизнес-статусу:
        // ни save, ни повторный PaymentCompleted
        Payment result = service.processOrderCreated(orderCreated("100.00", "corr-7"));

        assertThat(result).isNull();
        verify(repository, never()).save(any(Payment.class));
    }

    @Test
    void processOrderCreated_whenDuplicateFailed_shouldSkipAndReturnNull() {
        Payment failed = Payment.start(orderId, new BigDecimal("100.00"));
        failed.fail();
        when(repository.findByOrderId(orderId)).thenReturn(Optional.of(failed));

        // платёж уже отклонён шлюзом — повторять бессмысленно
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
        // уходит наверх (listener решит: retry/DLT); вся транзакция откатится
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

        // шлюз отклонил: платёж FAILED (закоммитится — noRollbackFor),
        // NonRetryableException уходит наверх (listener: сразу DLT)
        assertThatThrownBy(() -> service.processOrderCreated(orderCreated("100.00", "corr-7")))
                .isInstanceOf(NonRetryableException.class);

        assertThat(savedStatuses).containsExactly(PaymentStatus.PENDING, PaymentStatus.FAILED);
        verify(repository, times(2)).save(any(Payment.class));
    }

    // ---------- ручной REST-платёж ----------

    @Test
    void createPayment_whenGatewayOk_shouldComplete() {
        when(repository.save(any(Payment.class))).thenAnswer(inv -> inv.getArgument(0));

        PaymentResponse response = service.createPayment(
                new PaymentRequest(orderId, new BigDecimal("50.00")));

        assertThat(response.status()).isEqualTo(PaymentStatus.COMPLETED);
        assertThat(response.amount()).isEqualByComparingTo("50.00");
    }

    @Test
    void createPayment_whenGatewayDown_shouldFailClientMayRetryViaHttp() {
        simulator.gatewayDown();
        when(repository.save(any(Payment.class))).thenAnswer(inv -> inv.getArgument(0));

        // у REST нет retry-очереди: любой сбой шлюза -> FAILED в ответе,
        // клиент может просто повторить запрос
        PaymentResponse response = service.createPayment(
                new PaymentRequest(orderId, new BigDecimal("50.00")));

        assertThat(response.status()).isEqualTo(PaymentStatus.FAILED);
    }

    @Test
    void createPayment_whenDeclined_shouldFail() {
        simulator.declineAll();
        when(repository.save(any(Payment.class))).thenAnswer(inv -> inv.getArgument(0));

        PaymentResponse response = service.createPayment(
                new PaymentRequest(orderId, new BigDecimal("50.00")));

        assertThat(response.status()).isEqualTo(PaymentStatus.FAILED);
    }

    @Test
    void getPayment_whenExists_shouldReturn() {
        Payment payment = Payment.start(orderId, new BigDecimal("100.00"));
        payment.complete();
        when(repository.findById(payment.getId())).thenReturn(Optional.of(payment));

        PaymentResponse response = service.getPayment(payment.getId());

        assertThat(response.id()).isEqualTo(payment.getId());
        assertThat(response.status()).isEqualTo(PaymentStatus.COMPLETED);
    }

    @Test
    void getPayment_whenMissing_shouldThrowNotFound() {
        when(repository.findById(any(UUID.class))).thenReturn(Optional.empty());

        assertThatThrownBy(() -> service.getPayment(UUID.randomUUID()))
                .isInstanceOf(NotFoundException.class)
                .hasMessageContaining("Payment not found");
    }

    // ---------- saga-компенсация — заглушка до задачи 20 ----------

    @Test
    void handleOrderCancelled_shouldBeStubUntilTask20() {
        // ЗАГЛУШКА (ветка learn, P5): возврат средств (COMPLETED -> REFUNDED
        // + PaymentRefunded) вырезан — тест фиксирует RED-состояние
        // с наводящим сообщением.
        OrderCancelledEvent cancelled = OrderCancelledEvent.forOrder(orderId, "corr-saga");
        assertThatThrownBy(() -> service.handleOrderCancelled(cancelled))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("задача 20");
    }
}
