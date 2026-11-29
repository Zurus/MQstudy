package com.example.mq.order.domain;

/**
 * Статусы заказа.
 * Этап 1 используются CREATED / PAID / FAILED;
 * CANCELLED оставлен для этапов 2-7 (отмена, saga).
 */
public enum OrderStatus {
    CREATED,
    PAID,
    CANCELLED,
    FAILED
}
