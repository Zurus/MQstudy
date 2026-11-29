package com.example.mq.order.service;

import com.example.mq.order.api.CreateOrderRequest;
import com.example.mq.order.api.NotFoundException;
import com.example.mq.order.api.OrderResponse;
import com.example.mq.order.domain.Order;
import com.example.mq.order.domain.OrderStatus;
import com.example.mq.order.persistence.OrderRepository;
import com.example.mq.order.payment.PaymentClient;
import com.example.mq.common.PaymentResponse;
import com.example.mq.common.PaymentStatus;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.web.client.ResourceAccessException;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class OrderServiceTest {

    @Mock
    private OrderRepository repository;

    @Mock
    private PaymentClient paymentClient;

    private OrderService service;

    private final UUID orderId = UUID.randomUUID();
    private final BigDecimal amount = new BigDecimal("150.00");

    @BeforeEach
    void setUp() {
        service = new OrderService(repository, paymentClient, new OrderMapper());
    }

    private PaymentResponse payment(PaymentStatus status) {
        return new PaymentResponse(UUID.randomUUID(), orderId, amount, status, Instant.now());
    }

    @Test
    void createOrder_whenPaymentCompleted_orderBecomesPaid() {
        when(repository.save(any(Order.class))).thenAnswer(inv -> inv.getArgument(0));
        when(paymentClient.createPayment(any())).thenReturn(payment(PaymentStatus.COMPLETED));

        OrderResponse response = service.createOrder(new CreateOrderRequest("customer-1", amount));

        assertThat(response.status()).isEqualTo(OrderStatus.PAID);
        assertThat(response.customerId()).isEqualTo("customer-1");
        assertThat(response.amount()).isEqualByComparingTo(amount);
    }

    @Test
    void createOrder_whenPaymentFailed_orderBecomesFailed() {
        when(repository.save(any(Order.class))).thenAnswer(inv -> inv.getArgument(0));
        when(paymentClient.createPayment(any())).thenReturn(payment(PaymentStatus.FAILED));

        OrderResponse response = service.createOrder(new CreateOrderRequest("customer-1", amount));

        assertThat(response.status()).isEqualTo(OrderStatus.FAILED);
    }

    @Test
    void createOrder_whenPaymentServiceDown_orderBecomesFailed() {
        when(repository.save(any(Order.class))).thenAnswer(inv -> inv.getArgument(0));
        when(paymentClient.createPayment(any()))
                .thenThrow(new ResourceAccessException("Connection refused"));

        OrderResponse response = service.createOrder(new CreateOrderRequest("customer-1", amount));

        assertThat(response.status()).isEqualTo(OrderStatus.FAILED);
    }

    @Test
    void createOrder_whenPaymentPending_orderStaysCreated() {
        when(repository.save(any(Order.class))).thenAnswer(inv -> inv.getArgument(0));
        when(paymentClient.createPayment(any())).thenReturn(payment(PaymentStatus.PENDING));

        OrderResponse response = service.createOrder(new CreateOrderRequest("customer-1", amount));

        assertThat(response.status()).isEqualTo(OrderStatus.CREATED);
    }

    @Test
    void getOrder_whenExists_shouldReturn() {
        Order order = Order.create("customer-1", amount);
        order.markPaid();
        when(repository.findById(order.getId())).thenReturn(java.util.Optional.of(order));

        OrderResponse response = service.getOrder(order.getId());

        assertThat(response.status()).isEqualTo(OrderStatus.PAID);
    }

    @Test
    void getOrder_whenMissing_shouldThrowNotFound() {
        when(repository.findById(any(UUID.class))).thenReturn(java.util.Optional.empty());

        assertThatThrownBy(() -> service.getOrder(UUID.randomUUID()))
                .isInstanceOf(NotFoundException.class)
                .hasMessageContaining("Order not found");
    }

    @Test
    void listOrders_shouldMapAll() {
        Order first = Order.create("customer-1", amount);
        Order second = Order.create("customer-2", amount);
        when(repository.findAllByOrderByCreatedAtDesc()).thenReturn(List.of(first, second));

        List<OrderResponse> response = service.listOrders();

        assertThat(response).hasSize(2);
        // сервис сохраняет порядок, который дал repository (сортировка — ответственность репозитория)
        assertThat(response).extracting(OrderResponse::customerId)
                .containsExactly("customer-1", "customer-2");
    }
}
