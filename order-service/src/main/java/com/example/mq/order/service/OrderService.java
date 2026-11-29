package com.example.mq.order.service;

import com.example.mq.order.api.CreateOrderRequest;
import com.example.mq.order.api.NotFoundException;
import com.example.mq.order.api.OrderResponse;
import com.example.mq.order.domain.Order;
import com.example.mq.order.domain.OrderStatus;
import com.example.mq.order.persistence.OrderRepository;
import com.example.mq.order.payment.PaymentClient;
import com.example.mq.common.PaymentRequest;
import com.example.mq.common.PaymentResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.web.client.RestClientException;

import java.util.List;
import java.util.UUID;

/**
 * Логика заказа.
 *
 * ВАЖНО (учебный момент, раскрывается в README): createOrder() намеренно
 * НЕ обёрнута в одну транзакцию. Заказ сначала фиксируется в БД со статусом
 * CREATED (отдельная транзакция repository.save), потом идёт HTTP-вызов в
 * payment-service, потом статус обновляется ВТОРОЙ транзакцией.
 * Это «две независимые записи» — проблема, которую на этапах 2-4 будем
 * решать асинхронно (события, outbox).
 */
@Service
public class OrderService {

    private static final Logger log = LoggerFactory.getLogger(OrderService.class);

    private final OrderRepository repository;
    private final PaymentClient paymentClient;
    private final OrderMapper mapper;

    public OrderService(OrderRepository repository, PaymentClient paymentClient, OrderMapper mapper) {
        this.repository = repository;
        this.paymentClient = paymentClient;
        this.mapper = mapper;
    }

    public OrderResponse createOrder(CreateOrderRequest request) {
        // 1) Зафиксируем заказ CREATED — отдельная транзакция, уже закоммичена.
        Order order = repository.save(Order.create(request.customerId(), request.amount()));

        // 2) Синхронный HTTP-вызов в payment-service.
        PaymentResponse payment;
        try {
            payment = paymentClient.createPayment(new PaymentRequest(order.getId(), order.getAmount()));
        } catch (RestClientException e) {
            // payment-service недоступен / вернул 4xx-5xx.
            // Этап 1: не оставляем заказ «висеть» — помечаем FAILED (в проде
            // здесь были бы retry/очередь — см. этапы 2-4).
            log.error("Payment service error for order {}: {}", order.getId(), e.getMessage());
            order.markFailed();
            return mapper.toResponse(repository.save(order));
        }

        // 3) Обновим статус — вторая транзакция.
        switch (payment.status()) {
            case COMPLETED -> order.markPaid();
            case FAILED -> order.markFailed();
            case PENDING -> log.warn(
                    "Payment {} for order {} is PENDING; order stays CREATED (not expected in stage 1)",
                    payment.id(), order.getId());
        }
        return mapper.toResponse(repository.save(order));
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
