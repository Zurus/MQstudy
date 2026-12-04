package com.example.mq.common;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/**
 * Доменное событие «платёж возвращён» (производитель — payment-service,
 * потребитель — order-service; этап 8, saga).
 *
 * Публикуется при компенсационной отмене: order-service получил
 * InventoryFailed, перевёл заказ PAID -> CANCELLING и опубликовал
 * OrderCancelled; payment-service вернул средства (COMPLETED -> REFUNDED)
 * и публикует PaymentRefunded. Получив его, order-service переводит заказ
 * CANCELLING -> CANCELLED (компенсация завершена).
 *
 * correlationId переносится из OrderCancelledEvent — один и тот же
 * идентификатор проходит весь путь сценария.
 */
public record PaymentRefundedEvent(
        UUID eventId,
        UUID paymentId,
        UUID orderId,
        BigDecimal amount,
        Instant occurredAt,
        String correlationId) {

    public static PaymentRefundedEvent forRefund(UUID paymentId, UUID orderId,
                                                 BigDecimal amount, String correlationId) {
        return new PaymentRefundedEvent(UUID.randomUUID(), paymentId, orderId, amount,
                Instant.now(), correlationId);
    }
}
