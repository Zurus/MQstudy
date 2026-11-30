package com.example.mq.order.service;

import com.example.mq.common.OrderCreatedEvent;
import com.example.mq.common.PaymentCompletedEvent;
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
 * Логика заказа (этап 2 — асинхронная интеграция через RabbitMQ).
 *
 * createOrder(): заказ фиксируется в БД со статусом CREATED и публикуется
 * событие OrderCreated. Платёж пройдёт ПОЗЖЕ — когда payment-service
 * обработает событие и ответит PaymentCompleted (см. handlePaymentCompleted).
 * Ответ клиенту возвращается сразу, статус PAID приходит асинхронно.
 *
 * Учебное замечание: запись заказа и публикация события — это ВСЁ ЕЩЁ две
 * независимые операции (БД + брокер). Если падает брокер, заказ останется
 * CREATED без события. Глобальную консистентность («outbox») делаем на этапе 4.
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
        Order order = repository.save(Order.create(request.customerId(), request.amount()));
        String cid = StringUtils.hasText(correlationId)
                ? correlationId.trim()
                : UUID.randomUUID().toString();

        OrderCreatedEvent event = OrderCreatedEvent.forOrder(
                order.getId(), order.getCustomerId(), order.getAmount(), cid);
        orderEvents.publishOrderCreated(event);

        log.info("Order {} created (CREATED), OrderCreated published (correlationId={})",
                order.getId(), cid);
        return mapper.toResponse(order);
    }

    /**
     * Обработка PaymentCompleted: CREATED -> PAID.
     * Повторное событие и неизвестные заказы просто логируются и ack'ятся
     * (идемпотентно: повтор не ломает состояние). Ошибки доставки/обработки
     * (retry, DLQ) обрабатываются уровнем выше — в PaymentCompletedListener.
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
