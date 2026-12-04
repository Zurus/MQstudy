package com.example.mq.order.service;

import com.example.mq.order.api.OrderResponse;
import com.example.mq.order.domain.Order;
import org.springframework.stereotype.Component;

@Component
public class OrderMapper {

    public OrderResponse toResponse(Order order) {
        return new OrderResponse(
                order.getId(),
                order.getCustomerId(),
                order.getAmount(),
                order.getProductId(),
                order.getQuantity(),
                order.getStatus(),
                order.getCorrelationId(),
                order.getCreatedAt(),
                order.getUpdatedAt());
    }
}
