package com.example.mq.order.domain;

/**
 * Статусы заказа (этап 8 — saga).
 *
 * <pre>
 *  успешный сценарий:
 *    CREATED --PaymentCompleted--> PAID --InventoryReserved--> CONFIRMED
 *
 *  сбойный сценарий (компенсация):
 *    CREATED --PaymentCompleted--> PAID --InventoryFailed--> CANCELLING
 *    CANCELLING --PaymentRefunded--> CANCELLED
 *
 *  сбой до оплаты (компенсация не нужна):
 *    CREATED --InventoryFailed--> FAILED
 *
 *  ручная отмена (этап 4):
 *    CREATED --(REST)--> CANCELLED
 * </pre>
 */
public enum OrderStatus {
    CREATED,
    PAID,
    /** Этап 8: компенсация запущена (OrderCancelled опубликован), ждём PaymentRefunded. */
    CANCELLING,
    CANCELLED,
    /** Этап 8: saga завершена успешно (оплата + резерв товара). */
    CONFIRMED,
    /** Этап 8: saga упала до оплаты — возвращать нечего. */
    FAILED
}
