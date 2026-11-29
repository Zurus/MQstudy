package com.example.mq.payment.service;

import com.example.mq.common.OrderCreatedEvent;
import com.example.mq.common.PaymentCompletedEvent;
import com.example.mq.payment.api.NotFoundException;
import com.example.mq.payment.domain.Payment;
import com.example.mq.payment.events.PaymentEventPublisher;
import com.example.mq.payment.persistence.PaymentRepository;
import com.example.mq.payment.simulator.PaymentSimulator;
import com.example.mq.common.PaymentRequest;
import com.example.mq.common.PaymentResponse;
import com.example.mq.common.PaymentStatus;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.math.BigDecimal;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class PaymentServiceTest {

    @Mock
    private PaymentRepository repository;

    @Mock
    private PaymentEventPublisher paymentEvents;

    private PaymentSimulator simulator;
    private PaymentService service;

    private final UUID orderId = UUID.randomUUID();

    @BeforeEach
    void setUp() {
        simulator = new PaymentSimulator();
        service = new PaymentService(repository, simulator, paymentEvents, new PaymentMapper());
    }

    private OrderCreatedEvent orderCreated(String amount, String correlationId) {
        return OrderCreatedEvent.forOrder(orderId, "customer-1", new BigDecimal(amount), correlationId);
    }

    // ---------- этап 2: событийный поток ----------

    @Test
    void handleOrderCreated_whenGatewayOk_shouldCompleteAndPublishPaymentCompleted() {
        when(repository.findByOrderId(orderId)).thenReturn(Optional.empty());
        when(repository.save(any(Payment.class))).thenAnswer(inv -> inv.getArgument(0));

        service.handleOrderCreated(orderCreated("100.00", "corr-7"));

        // платёж: PENDING -> COMPLETED, тот же orderId
        ArgumentCaptor<Payment> paymentCaptor = ArgumentCaptor.forClass(Payment.class);
        verify(repository).save(paymentCaptor.capture());
        assertThat(paymentCaptor.getValue().getStatus()).isEqualTo(PaymentStatus.COMPLETED);
        assertThat(paymentCaptor.getValue().getOrderId()).isEqualTo(orderId);

        // опубликован PaymentCompleted с переносом correlationId
        ArgumentCaptor<PaymentCompletedEvent> eventCaptor =
                ArgumentCaptor.forClass(PaymentCompletedEvent.class);
        verify(paymentEvents).publishPaymentCompleted(eventCaptor.capture());
        PaymentCompletedEvent event = eventCaptor.getValue();
        assertThat(event.eventId()).isNotNull();
        assertThat(event.paymentId()).isEqualTo(paymentCaptor.getValue().getId());
        assertThat(event.orderId()).isEqualTo(orderId);
        assertThat(event.amount()).isEqualByComparingTo("100.00");
        assertThat(event.occurredAt()).isNotNull();
        assertThat(event.correlationId()).isEqualTo("corr-7");
    }

    @Test
    void handleOrderCreated_whenDuplicate_shouldSkipWithoutPublish() {
        when(repository.findByOrderId(orderId))
                .thenReturn(Optional.of(Payment.start(orderId, new BigDecimal("100.00"))));

        service.handleOrderCreated(orderCreated("100.00", "corr-7"));

        verify(repository, never()).save(any(Payment.class));
        verify(paymentEvents, never()).publishPaymentCompleted(any());
    }

    @Test
    void handleOrderCreated_whenSimulatorFails_shouldFailWithoutPublish() {
        simulator.failAll();
        when(repository.findByOrderId(orderId)).thenReturn(Optional.empty());
        when(repository.save(any(Payment.class))).thenAnswer(inv -> inv.getArgument(0));

        service.handleOrderCreated(orderCreated("100.00", "corr-7"));

        ArgumentCaptor<Payment> paymentCaptor = ArgumentCaptor.forClass(Payment.class);
        verify(repository).save(paymentCaptor.capture());
        assertThat(paymentCaptor.getValue().getStatus()).isEqualTo(PaymentStatus.FAILED);
        // этапа 2: события PaymentFailed ещё нет
        verify(paymentEvents, never()).publishPaymentCompleted(any());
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
    void createPayment_whenSimulatorFails_shouldFail() {
        simulator.failAll();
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
