package com.example.mq.order.api;

/**
 * Конфликт состояния (RFC 7807 → 409): действие невозможно в текущем
 * статусе ресурса (пример: отмена уже оплаченного заказа).
 */
public class ConflictException extends RuntimeException {

    public ConflictException(String message) {
        super(message);
    }
}
