package com.example.mq.order.service;

import com.example.mq.common.OrderCreatedEvent;
import com.example.mq.common.PaymentCompletedEvent;
import com.example.mq.common.errors.EventPublishException;
import com.example.mq.order.api.CreateOrderRequest;
import com.example.mq.order.api.NotFoundException;
import com.example.mq.order.api.OrderResponse;
import com.example.mq.order.domain.Order;
import com.example.mq.order.domain.OrderStatus;
import com.example.mq.order.events.OrderEventPublisher;
import com.example.mq.order.persistence.OrderRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.math.BigDecimal;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Unit-тесты OrderService (этап 2): создание заказа + публикация OrderCreated,
 * обработка PaymentCompleted (CREATED -> PAID).
 */
@ExtendWith(MockitoExtension.class)
class OrderServiceTest {

    @Mock
    private OrderRepository repository;

    @Mock
    private OrderEventPublisher orderEvents;

    private OrderService service;

    private final UUID orderId = UUID.randomUUID();
    private final BigDecimal amount = new BigDecimal("150.00");

    @BeforeEach
    void setUp() {
        service = new OrderService(repository, orderEvents, new OrderMapper());
    }

    private PaymentCompletedEvent paymentCompleted(UUID id) {
        return PaymentCompletedEvent.forPayment(UUID.randomUUID(), id, amount, "corr-1");
    }

    @Test
    void createOrder_shouldSaveCreatedAndPublishOrderCreated() {
        when(repository.save(any(Order.class))).thenAnswer(inv -> inv.getArgument(0));

        OrderResponse response = service.createOrder(
                new CreateOrderRequest("customer-1", amount), "corr-1");

        // заказ сохраняется со статусом CREATED, ответ возвращается сразу (асинхронный поток)
        assertThat(response.status()).isEqualTo(OrderStatus.CREATED);
        assertThat(response.customerId()).isEqualTo("customer-1");
        assertThat(response.amount()).isEqualByComparingTo(amount);

        // и публикуется событие OrderCreated со всеми полями контракта
        ArgumentCaptor<OrderCreatedEvent> captor = ArgumentCaptor.forClass(OrderCreatedEvent.class);
        verify(orderEvents).publishOrderCreated(captor.capture());
        OrderCreatedEvent event = captor.getValue();
        assertThat(event.eventId()).isNotNull();
        assertThat(event.orderId()).isEqualTo(response.id());
        assertThat(event.customerId()).isEqualTo("customer-1");
        assertThat(event.amount()).isEqualByComparingTo(amount);
        assertThat(event.occurredAt()).isNotNull();
        assertThat(event.correlationId()).isEqualTo("corr-1");
    }

    @Test
    void createOrder_whenNoCorrelationIdHeader_shouldGenerateNew() {
        when(repository.save(any(Order.class))).thenAnswer(inv -> inv.getArgument(0));

        service.createOrder(new CreateOrderRequest("customer-1", amount), null);

        ArgumentCaptor<OrderCreatedEvent> captor = ArgumentCaptor.forClass(OrderCreatedEvent.class);
        verify(orderEvents).publishOrderCreated(captor.capture());
        // correlationId из заголовка не пришёл -> сгенерирован новый, не пустой
        assertThat(captor.getValue().correlationId()).isNotBlank();
    }

    @Test
    void createOrder_whenBlankCorrelationIdHeader_shouldGenerateNew() {
        when(repository.save(any(Order.class))).thenAnswer(inv -> inv.getArgument(0));

        service.createOrder(new CreateOrderRequest("customer-1", amount), "   ");

        ArgumentCaptor<OrderCreatedEvent> captor = ArgumentCaptor.forClass(OrderCreatedEvent.class);
        verify(orderEvents).publishOrderCreated(captor.capture());
        assertThat(captor.getValue().correlationId()).isNotBlank();
    }

    @Test
    void createOrder_whenBrokerDoesNotConfirm_shouldPropagateAndOrderStaysCreated() {
        when(repository.save(any(Order.class))).thenAnswer(inv -> inv.getArgument(0));
        doThrow(new EventPublishException("OrderCreated not confirmed by broker"))
                .when(orderEvents).publishOrderCreated(any());

        // publisher confirms: публикация не подтверждена -> событие не считается
        // доставленным, сбой идёт наверх (REST получит 500)
        assertThatThrownBy(() -> service.createOrder(
                new CreateOrderRequest("customer-1", amount), "corr-1"))
                .isInstanceOf(EventPublishException.class);

        // учебный эффект отсутствия outbox'а: заказ закоммичен CREATED, а события
        // в брокере нет (расхождение БД и MQ — чиним на этапе 4)
        ArgumentCaptor<Order> captor = ArgumentCaptor.forClass(Order.class);
        verify(repository).save(captor.capture());
        assertThat(captor.getValue().getStatus()).isEqualTo(OrderStatus.CREATED);
    }

    @Test
    void handlePaymentCompleted_whenOrderCreated_shouldMarkPaid() {
        Order order = Order.create("customer-1", amount);
        when(repository.findById(order.getId())).thenReturn(Optional.of(order));
        when(repository.save(any(Order.class))).thenAnswer(inv -> inv.getArgument(0));

        service.handlePaymentCompleted(paymentCompleted(order.getId()));

        assertThat(order.getStatus()).isEqualTo(OrderStatus.PAID);
        verify(repository).save(order);
    }

    @Test
    void handlePaymentCompleted_whenOrderMissing_shouldNotThrow() {
        when(repository.findById(any(UUID.class))).thenReturn(Optional.empty());

        // неизвестный заказ: событие логируется и просто ack'ится (DLQ — этап 3)
        service.handlePaymentCompleted(paymentCompleted(UUID.randomUUID()));

        verify(repository, never()).save(any(Order.class));
    }

    @Test
    void handlePaymentCompleted_whenOrderAlreadyPaid_shouldIgnore() {
        Order order = Order.create("customer-1", amount);
        order.markPaid();
        when(repository.findById(order.getId())).thenReturn(Optional.of(order));

        service.handlePaymentCompleted(paymentCompleted(order.getId()));

        assertThat(order.getStatus()).isEqualTo(OrderStatus.PAID);
        verify(repository, never()).save(any(Order.class));
    }

    @Test
    void getOrder_whenExists_shouldReturn() {
        Order order = Order.create("customer-1", amount);
        order.markPaid();
        when(repository.findById(order.getId())).thenReturn(Optional.of(order));

        OrderResponse response = service.getOrder(order.getId());

        assertThat(response.status()).isEqualTo(OrderStatus.PAID);
    }

    @Test
    void getOrder_whenMissing_shouldThrowNotFound() {
        when(repository.findById(any(UUID.class))).thenReturn(Optional.empty());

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
        assertThat(response).extracting(OrderResponse::customerId)
                .containsExactly("customer-1", "customer-2");
    }
}
