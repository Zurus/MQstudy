package com.example.mq.common;

import jakarta.validation.constraints.Digits;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;

import java.math.BigDecimal;
import java.util.UUID;

/**
 * Запрос на создание/обработку платежа.
 * Общая модель: её использует и payment-service (REST-тело),
 * и order-service (вызов через RestClient).
 */
public record PaymentRequest(
        @NotNull UUID orderId,
        @NotNull @Positive @Digits(integer = 15, fraction = 2) BigDecimal amount) {
}
