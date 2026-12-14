package com.example.mq.order.service;

import com.example.mq.common.EventContracts;
import com.example.mq.common.InventoryFailedEvent;
import com.example.mq.common.InventoryReservedEvent;
import com.example.mq.common.OrderCancelledEvent;
import com.example.mq.common.OrderCreatedEvent;
import com.example.mq.common.OrderPaidEvent;
import com.example.mq.common.PaymentCompletedEvent;
import com.example.mq.common.PaymentRefundedEvent;
import com.example.mq.common.errors.EventPublishException;
import com.example.mq.order.api.ConflictException;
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
 * Unit-тесты базовой state machine OrderService (ветка learn, P5):
 * CREATED -> PAID -> (CONFIRMED/FAILED — задачи 19/20, заглушки).
 *
 * <p>ЗАГЛУШКА (ветка learn, P5): тесты saga-хандлеров (InventoryReserved/
 * InventoryFailed/PaymentRefunded), идемпотентности по eventId (маркеры)
 * и fault-симуляций вырезаны — вернутся задачами 15-20 (тесты задач
 * появятся в модуле tasks, P7+).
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

        // заказ сохраняется со статусом CREATED, ответ возвращается сразу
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
        // событие несёт ТЕКУЩУЮ версию схемы из контракта
        assertThat(event.eventVersion())
                .isEqualTo(EventContracts.ORDER_CREATED.currentVersion());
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

        // публикация не подтверждена -> сбой идёт наверх (REST получит 500)
        assertThatThrownBy(() -> service.createOrder(
                new CreateOrderRequest("customer-1", amount), "corr-1"))
                .isInstanceOf(EventPublishException.class);

        // заказ закоммичен CREATED, а события в брокере нет
        // (расхождение БД/MQ; в Kafka-режиме окно закрывает outbox — задача 17)
        ArgumentCaptor<Order> captor = ArgumentCaptor.forClass(Order.class);
        verify(repository).save(captor.capture());
        assertThat(captor.getValue().getStatus()).isEqualTo(OrderStatus.CREATED);
    }

    @Test
    void handlePaymentCompleted_whenOrderCreated_shouldMarkPaidAndPublishOrderPaid() {
        Order order = Order.create("customer-1", amount);
        when(repository.findById(order.getId())).thenReturn(Optional.of(order));
        when(repository.save(any(Order.class))).thenAnswer(inv -> inv.getArgument(0));

        service.handlePaymentCompleted(paymentCompleted(order.getId()));

        assertThat(order.getStatus()).isEqualTo(OrderStatus.PAID);
        verify(repository).save(order);

        // переход в PAID публикует OrderPaid
        ArgumentCaptor<OrderPaidEvent> captor = ArgumentCaptor.forClass(OrderPaidEvent.class);
        verify(orderEvents).publishOrderPaid(captor.capture());
        OrderPaidEvent paid = captor.getValue();
        assertThat(paid.orderId()).isEqualTo(order.getId());
        assertThat(paid.amount()).isEqualByComparingTo(amount);
        assertThat(paid.correlationId()).isEqualTo("corr-1");
    }

    @Test
    void handlePaymentCompleted_whenOrderMissing_shouldNotThrow() {
        when(repository.findById(any(UUID.class))).thenReturn(Optional.empty());

        // неизвестный заказ: событие логируется и просто ack'ится
        service.handlePaymentCompleted(paymentCompleted(UUID.randomUUID()));

        verify(repository, never()).save(any(Order.class));
        verify(orderEvents, never()).publishOrderPaid(any());
    }

    @Test
    void handlePaymentCompleted_whenOrderAlreadyPaid_shouldIgnoreAndNotPublishOrderPaid() {
        Order order = Order.create("customer-1", amount);
        order.markPaid();
        when(repository.findById(order.getId())).thenReturn(Optional.of(order));

        service.handlePaymentCompleted(paymentCompleted(order.getId()));

        assertThat(order.getStatus()).isEqualTo(OrderStatus.PAID);
        verify(repository, never()).save(any(Order.class));
        // повтор PaymentCompleted не публикует второй OrderPaid (защита по статусу)
        verify(orderEvents, never()).publishOrderPaid(any());
    }

    @Test
    void cancelOrder_whenCreated_shouldCancelAndPublishOrderCancelled() {
        Order order = Order.create("customer-1", amount, "corr-cancel-1");
        when(repository.findById(order.getId())).thenReturn(Optional.of(order));
        when(repository.save(any(Order.class))).thenAnswer(inv -> inv.getArgument(0));

        OrderResponse response = service.cancelOrder(order.getId());

        assertThat(order.getStatus()).isEqualTo(OrderStatus.CANCELLED);
        assertThat(response.status()).isEqualTo(OrderStatus.CANCELLED);

        // событие OrderCancelled уходит с тем же correlationId, что и OrderCreated
        ArgumentCaptor<OrderCancelledEvent> captor =
                ArgumentCaptor.forClass(OrderCancelledEvent.class);
        verify(orderEvents).publishOrderCancelled(captor.capture());
        assertThat(captor.getValue().orderId()).isEqualTo(order.getId());
        assertThat(captor.getValue().correlationId()).isEqualTo("corr-cancel-1");
    }

    @Test
    void cancelOrder_whenAlreadyCancelled_shouldBeIdempotentNoOp() {
        Order order = Order.create("customer-1", amount, "corr-cancel-2");
        order.markCancelled();
        when(repository.findById(order.getId())).thenReturn(Optional.of(order));

        OrderResponse response = service.cancelOrder(order.getId());

        assertThat(response.status()).isEqualTo(OrderStatus.CANCELLED);
        verify(repository, never()).save(any(Order.class));
        verify(orderEvents, never()).publishOrderCancelled(any());
    }

    @Test
    void cancelOrder_whenPaid_shouldThrowConflict() {
        Order order = Order.create("customer-1", amount);
        order.markPaid();
        when(repository.findById(order.getId())).thenReturn(Optional.of(order));

        assertThatThrownBy(() -> service.cancelOrder(order.getId()))
                .isInstanceOf(ConflictException.class)
                .hasMessageContaining("PAID");

        verify(orderEvents, never()).publishOrderCancelled(any());
    }

    @Test
    void cancelOrder_whenUnknown_shouldThrowNotFound() {
        when(repository.findById(any(UUID.class))).thenReturn(Optional.empty());

        assertThatThrownBy(() -> service.cancelOrder(UUID.randomUUID()))
                .isInstanceOf(NotFoundException.class);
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

    // ---------- saga-хандлеры — заглушки до задач 19/20 ----------

    @Test
    void sagaHandlers_shouldBeStubsUntilTasks19_20() {
        // ЗАГЛУШКА (ветка learn, P5): saga happy path и компенсации вырезаны.
        // Тест фиксирует RED-состояние с наводящим сообщением: полная saga
        // вернётся задачами 19/20 (тесты задач — в модуле tasks, P7+).
        InventoryReservedEvent reserved = InventoryReservedEvent.forOrder(
                orderId, "product-1", 1, "corr-saga");
        assertThatThrownBy(() -> service.handleInventoryReserved(reserved))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("задача 19");

        InventoryFailedEvent failed = InventoryFailedEvent.forOrder(
                orderId, "out of stock", "corr-saga");
        assertThatThrownBy(() -> service.handleInventoryFailed(failed))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("задача 20");

        PaymentRefundedEvent refunded = PaymentRefundedEvent.forRefund(
                UUID.randomUUID(), orderId, amount, "corr-saga");
        assertThatThrownBy(() -> service.handlePaymentRefunded(refunded))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("задача 20");
    }
}
