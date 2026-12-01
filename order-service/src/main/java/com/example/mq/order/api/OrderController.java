package com.example.mq.order.api;

import com.example.mq.order.service.OrderService;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.UUID;

@RestController
@RequestMapping("/api/orders")
public class OrderController {

    private final OrderService orderService;

    public OrderController(OrderService orderService) {
        this.orderService = orderService;
    }

    /**
     * Создать заказ (этап 2: асинхронно). Возвращает 201 со статусом CREATED;
     * статус PAID придёт позже, когда платёж будет проведён по событию.
     *
     * Заголовок X-Correlation-Id (необязательный): сквозной id сценария,
     * который пройдёт через все события. Если не задан — сгенерируется новый.
     */
    @PostMapping
    public ResponseEntity<OrderResponse> create(@Valid @RequestBody CreateOrderRequest request,
                                                @RequestHeader(value = "X-Correlation-Id",
                                                        required = false) String correlationId) {
        return ResponseEntity.status(HttpStatus.CREATED)
                .body(orderService.createOrder(request, correlationId));
    }

    @GetMapping("/{id}")
    public OrderResponse get(@PathVariable UUID id) {
        return orderService.getOrder(id);
    }

    @GetMapping
    public List<OrderResponse> list() {
        return orderService.listOrders();
    }

    /**
     * Отменить заказ (этап 4). CREATED → CANCELLED + событие OrderCancelled
     * (topic + audit-копия через fanout). Повторный вызов при CANCELLED —
     * идемпотентный no-op (200). PAID/FAILED → 409 Conflict.
     */
    @PostMapping("/{id}/cancel")
    public OrderResponse cancel(@PathVariable UUID id) {
        return orderService.cancelOrder(id);
    }
}
