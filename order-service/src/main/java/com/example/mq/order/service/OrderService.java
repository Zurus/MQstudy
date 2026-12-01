package com.example.mq.order.service;

import com.example.mq.common.OrderCancelledEvent;
import com.example.mq.common.OrderCreatedEvent;
import com.example.mq.common.OrderPaidEvent;
import com.example.mq.common.PaymentCompletedEvent;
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
import org.springframework.util.StringUtils;

import java.util.List;
import java.util.UUID;

/**
 * Логика заказа (этапы 2-4: асинхронная интеграция + маршрутизация).
 *
 * createOrder(): заказ фиксируется в БД со статусом CREATED, correlationId
 * сохраняется в заказе, публикуется событие OrderCreated (direct + topic +
 * fanout — см. OrderEventPublisher). Платёж пройдёт ПОЗЖЕ, по событию.
 * Ответ клиенту возвращается сразу, статус PAID приходит асинхронно.
 *
 * cancelOrder(): CREATED → CANCELLED + событие OrderCancelled (этап 4).
 *
 * Учебное замечание: запись заказа и публикация события — это ВСЁ ЕЩЁ две
 * независимые операции (БД + брокер). Если падает брокер, заказ останется
 * без события. Глобальную консистентность («outbox») делаем на этапе 5.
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
     * Создаёт заказ CREATED и публикует OrderCreated.
     *
     * @param correlationId id сценария из заголовка X-Correlation-Id;
     *                      если не передан — генерируется новый
     */
    public OrderResponse createOrder(CreateOrderRequest request, String correlationId) {
        String cid = StringUtils.hasText(correlationId)
                ? correlationId.trim()
                : UUID.randomUUID().toString();

        Order order = repository.save(
                Order.create(request.customerId(), request.amount(), cid));

        OrderCreatedEvent event = OrderCreatedEvent.forOrder(
                order.getId(), order.getCustomerId(), order.getAmount(), cid);
        orderEvents.publishOrderCreated(event);

        log.info("Order {} created (CREATED), OrderCreated published (correlationId={})",
                order.getId(), cid);
        return mapper.toResponse(order);
    }

    /**
     * Обработка PaymentCompleted: CREATED -> PAID, затем публикует OrderPaid
     * (этап 4: notification-service получит order.paid через topic exchange,
     * audit — копию через fanout).
     * Повторное событие и неизвестные заказы просто логируются и ack'ятся
     * (идемпотентно: повтор не ломает состояние, второй OrderPaid нет).
     * Ошибки доставки/обработки (retry, DLQ) обрабатывает PaymentCompletedListener.
     */
    @Transactional
    public void handlePaymentCompleted(PaymentCompletedEvent event) {
        Order order = repository.findById(event.orderId()).orElse(null);
        if (order == null) {
            log.warn("PaymentCompleted for unknown order {} (eventId={}, correlationId={}); "
                    + "message will be acked and discarded (no order to update)",
                    event.orderId(), event.eventId(), event.correlationId());
            return;
        }
        if (order.getStatus() != OrderStatus.CREATED) {
            log.info("Order {} is already {}; ignoring PaymentCompleted (eventId={}, "
                    + "correlationId={})",
                    order.getId(), order.getStatus(), event.eventId(), event.correlationId());
            return;
        }
        order.markPaid();
        repository.save(order);
        log.info("Order {} -> PAID (PaymentCompleted eventId={}, correlationId={})",
                order.getId(), event.eventId(), event.correlationId());

        // correlationId берём из события (он же сохранён в заказе) — один id во всём пути
        orderEvents.publishOrderPaid(OrderPaidEvent.forOrder(
                order.getId(), order.getAmount(), event.correlationId()));
    }

    /**
     * Отмена заказа (этап 4): CREATED → CANCELLED + событие OrderCancelled.
     * CANCELLED → идемпотентный no-op (повторный вызов не публикует дубль).
     * PAID/FAILED → {@link ConflictException} (409): оплаченный/сломанный
     * заказ отменять нельзя.
     */
    @Transactional
    public OrderResponse cancelOrder(UUID id) {
        Order order = repository.findById(id)
                .orElseThrow(() -> new NotFoundException("Order not found: " + id));

        if (order.getStatus() == OrderStatus.PAID
                || order.getStatus() == OrderStatus.FAILED) {
            throw new ConflictException("Order " + id + " is " + order.getStatus()
                    + " and cannot be cancelled");
        }
        if (order.getStatus() == OrderStatus.CANCELLED) {
            log.info("Order {} is already CANCELLED — idempotent no-op, no new event", id);
            return mapper.toResponse(order);
        }

        order.markCancelled();
        repository.save(order);
        orderEvents.publishOrderCancelled(OrderCancelledEvent.forOrder(
                order.getId(), order.getCorrelationId()));
        log.info("Order {} -> CANCELLED, OrderCancelled published (correlationId={})",
                id, order.getCorrelationId());
        return mapper.toResponse(order);
    }

    public OrderResponse getOrder(UUID id) {
        return repository.findById(id)
                .map(mapper::toResponse)
                .orElseThrow(() -> new NotFoundException("Order not found: " + id));
    }

    public List<OrderResponse> listOrders() {
        return repository.findAllByOrderByCreatedAtDesc().stream()
                .map(mapper::toResponse)
                .toList();
    }
}
