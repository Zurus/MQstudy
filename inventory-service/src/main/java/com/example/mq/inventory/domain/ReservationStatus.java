package com.example.mq.inventory.domain;

/**
 * Статусы резерва товара.
 * FAILED — «товара нет» (non-retryable, повтор бессмыслен), причина — в reason.
 */
public enum ReservationStatus {
    RESERVED,
    FAILED
}
