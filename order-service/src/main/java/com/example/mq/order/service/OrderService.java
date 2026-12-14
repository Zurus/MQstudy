package com.example.mq.order.service;

import com.example.mq.common.InventoryFailedEvent;
import com.example.mq.common.InventoryReservedEvent;
import com.example.mq.common.OrderCancelledEvent;
import com.example.mq.common.OrderCreatedEvent;
import com.example.mq.common.OrderPaidEvent;
import com.example.mq.common.PaymentCompletedEvent;
import com.example.mq.common.PaymentRefundedEvent;
import com.example.mq.order.api.ConflictException;
import com.example.mq.order.api.CreateOrderRequest;
import com.example.mq.order.api.NotFoundException;
import com.example.mq.order.api.OrderResponse;
import com.example.mq.order.domain.Order;
import com.example.mq.order.domain.OrderStatus;
import com.example.mq.order.events.OrderEventPublisher;
import com.example.mq.order.persistence.OrderRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;
import java.util.UUID;

/**
 * Бизнес-логика заказа — базовая state machine (ветка learn, P5).
 *
 * <pre>
 *   CREATED --PaymentCompleted--> PAID --InventoryReserved--> CONFIRMED
 *   CREATED --(REST cancel)------> CANCELLED
 * </pre>
 *
 * <p>ЗАГЛУШКА (ветка learn, P5): продвинутая согласованность вырезана —
 * saga-хандлеры и идемпотентность (маркеры eventId) вернутся задачами 15–20:
 * <ul>
 *   <li>{@link #handleInventoryReserved} — задача 18 (inbox) / 19 (saga happy);</li>
 *   <li>{@link #handleInventoryFailed} / {@link #handlePaymentRefunded} — задача 20 (компенсации).</li>
 * </ul>
 *
 * <p>Эталон (полная saga, тег reference/v1.0):
 * <pre>
 *   git show reference/v1.0:order-service/src/main/java/com/example/mq/order/service/OrderService.java
 * </pre>
 *
 * <p>Сохранено: createOrder (CREATED + OrderCreated), handlePaymentCompleted
 * (CREATED -> PAID + OrderPaid, без маркера — идемпотентность по eventId
 * вернёт задача 15), cancelOrder (CREATED -> CANCELLED + OrderCancelled).
 * Домен (Order/OrderStatus, все статусы), миграции и fault-симуляторы
 * остаются — таблицы processed_* будут пустыми до задач 15/18.
 */
@Service
public class OrderService {

    private static final Logger log = LoggerFactory.getLogger(OrderService.class);

    private final OrderRepository repository;
    private final OrderEventPublisher orderEvents;
    private final OrderMapper mapper;

    public OrderService(OrderRepository repository, OrderEventPublisher orderEvents,
                        OrderMapper mapper) {
        this.repository = repository;
        this.orderEvents = orderEvents;
        this.mapper = mapper;
    }

    /**
     * Создание заказа: сохраняем CREATED и публикуем OrderCreated
     * (в Kafka-режиме — запись в outbox в этой же транзакции, задача 17).
     */
    @Transactional
    public OrderResponse createOrder(CreateOrderRequest request, String correlationIdHeader) {
        String correlationId = (correlationIdHeader != null && !correlationIdHeader.isBlank())
                ? correlationIdHeader.trim()
                : UUID.randomUUID().toString();

        Order order = Order.create(request.customerId(), request.amount(),
                request.productId(), request.quantity(), correlationId);
        order = repository.save(order);
        log.info("Order {} created for customer {} (product={}, qty={}, correlationId={}).",
                order.getId(), order.getCustomerId(), order.getProductId(),
                order.getQuantity(), correlationId);

        orderEvents.publishOrderCreated(OrderCreatedEvent.forOrder(
                order.getId(), order.getCustomerId(), order.getAmount(),
                order.getProductId(), order.getQuantity(), correlationId));

        return mapper.toResponse(order);
    }

    /**
     * PaymentCompleted: CREATED -> PAID + OrderPaid (одна транзакция).
     *
     * <p>Без маркера eventId (идемпотентность — задача 15): дубль события
     * просто не пройдёт по статусу (PAID != CREATED — ignore).
     */
    @Transactional
    public void handlePaymentCompleted(PaymentCompletedEvent event) {
        Order order = repository.findById(event.orderId()).orElse(null);
        if (order == null) {
            log.warn("PaymentCompleted for unknown order {} (paymentId={}) — ignoring "
                    + "(correlationId={})", event.orderId(), event.paymentId(),
                    event.correlationId());
            return;
        }
        if (order.getStatus() != OrderStatus.CREATED) {
            log.warn("PaymentCompleted for order {} in status {} — ignoring (correlationId={})",
                    event.orderId(), order.getStatus(), event.correlationId());
            return;
        }

        order.markPaid();
        repository.save(order);
        log.info("Order {} -> PAID (paymentId={}, correlationId={})",
                event.orderId(), event.paymentId(), event.correlationId());
        orderEvents.publishOrderPaid(OrderPaidEvent.forOrder(
                order.getId(), order.getAmount(), event.correlationId()));
    }

    /**
     * ЗАГЛУШКА (ветка learn, P5): saga happy path вырезан.
     */
    @Transactional
    public void handleInventoryReserved(InventoryReservedEvent event) {
        throw new UnsupportedOperationException("задача 19: saga happy path — InventoryReserved: "
                + "PAID -> CONFIRMED + OrderConfirmed (маркер eventId/inbox — задача 18)");
    }

    /**
     * ЗАГЛУШКА (ветка learn, P5): saga-компенсация вырезана.
     */
    @Transactional
    public void handleInventoryFailed(InventoryFailedEvent event) {
        throw new UnsupportedOperationException("задача 20: saga-компенсация — InventoryFailed: "
                + "PAID -> CANCELLING + OrderCancelled / CREATED -> FAILED + OrderFailed");
    }

    /**
     * ЗАГЛУШКА (ветка learn, P5): завершение компенсации вырезано.
     */
    @Transactional
    public void handlePaymentRefunded(PaymentRefundedEvent event) {
        throw new UnsupportedOperationException("задача 20: saga-компенсация — PaymentRefunded: "
                + "CANCELLING -> CANCELLED (платёж возвращён)");
    }

    /**
     * Отмена через REST: CREATED -> CANCELLED + OrderCancelled.
     * Уже CANCELLED — idempotent no-op (повтор REST-запроса).
     */
    @Transactional
    public OrderResponse cancelOrder(UUID id) {
        Order order = repository.findById(id)
                .orElseThrow(() -> new NotFoundException("Order not found: " + id));
        if (order.getStatus() == OrderStatus.CANCELLED) {
            log.info("Cancel requested for order {} already CANCELLED — idempotent no-op.", id);
            return mapper.toResponse(order);
        }
        if (order.getStatus() != OrderStatus.CREATED) {
            throw new ConflictException("Order " + id + " is " + order.getStatus()
                    + " and cannot be cancelled via REST (задача 20: compensation via saga)");
        }
        order.markCancelled();
        order = repository.save(order);
        log.info("Order {} cancelled (correlationId={})", id, order.getCorrelationId());
        orderEvents.publishOrderCancelled(OrderCancelledEvent.forOrder(
                id, order.getCorrelationId()));
        return mapper.toResponse(order);
    }

    @Transactional(readOnly = true)
    public OrderResponse getOrder(UUID id) {
        Order order = repository.findById(id)
                .orElseThrow(() -> new NotFoundException("Order not found: " + id));
        return mapper.toResponse(order);
    }

    @Transactional(readOnly = true)
    public List<OrderResponse> listOrders() {
        return repository.findAllByOrderByCreatedAtDesc().stream()
                .map(mapper::toResponse)
                .toList();
    }
}
