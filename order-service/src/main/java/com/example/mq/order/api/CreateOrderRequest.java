package com.example.mq.order.api;

import jakarta.validation.constraints.Digits;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;
import jakarta.validation.constraints.Size;

import java.math.BigDecimal;

/**
 * Запрос на создание заказа (этап 8): заказ — это заказ КОНКРЕТНОГО товара.
 * productId/quantity обязательны: без товара saga не может зарезервировать
 * ничего (inventory-service сразу ответит InventoryFailed).
 */
public record CreateOrderRequest(
        @NotBlank @Size(max = 64) String customerId,
        @NotNull @Positive @Digits(integer = 15, fraction = 2) BigDecimal amount,
        @NotBlank @Size(max = 64) String productId,
        @NotNull @Positive @Digits(integer = 9, fraction = 0) Integer quantity) {

    /**
     * Наследие этапов 2-7 (unit-тесты без товара). REST-валидация не
     * прогоняется в unit-тестах; в продакшен-пути (REST) обязательны
     * productId/quantity — канонический конструктор выше.
     */
    public CreateOrderRequest(String customerId, BigDecimal amount) {
        this(customerId, amount, null, null);
    }
}
