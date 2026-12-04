package com.example.mq.common;

/** Статусы платежа (общий контракт). */
public enum PaymentStatus {
    PENDING,
    COMPLETED,
    FAILED,
    /** Этап 8 (saga): платёж возвращён клиенту (компенсация). */
    REFUNDED
}
