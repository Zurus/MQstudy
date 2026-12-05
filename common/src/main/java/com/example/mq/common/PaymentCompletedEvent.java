package com.example.mq.common;

import com.example.mq.common.EventEnvelopeCodec.HasEventMeta;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/**
 * Доменное событие «платёж проведён» (производитель — payment-service,
 * потребители — order-service [PAID] и inventory-service [резерв товара],
 * с этапа 8 оба по Kafka).
 *
 * correlationId переносится из OrderCreatedEvent — так один и тот же
 * идентификатор проходит весь путь сценария.
 *
 * productId/quantity (этап 8): перенос из OrderCreatedEvent — inventory-service
 * резервирует именно ЭТОТ товар в этом количестве.
 *
 * <p>Версии схемы payload'а (этап 8D):
 * <ul>
 *   <li><b>v1</b> (этапы 3-7): paymentId, orderId, amount;</li>
 *   <li><b>v2</b> (этап 8): + productId, quantity.</li>
 * </ul>
 */
public record PaymentCompletedEvent(
        UUID eventId,
        Integer eventVersion,
        UUID paymentId,
        UUID orderId,
        BigDecimal amount,
        String productId,
        Integer quantity,
        Instant occurredAt,
        String correlationId) implements HasEventMeta {

    /** Текущая версия схемы (этап 8: +productId/quantity). */
    public static final int CURRENT_VERSION = 2;

    /** Этап 8: канонический конструктор — с товаром и количеством. */
    public static PaymentCompletedEvent forPayment(UUID paymentId, UUID orderId,
                                                   BigDecimal amount, String productId,
                                                   Integer quantity, String correlationId) {
        return new PaymentCompletedEvent(UUID.randomUUID(), CURRENT_VERSION,
                paymentId, orderId, amount,
                productId, quantity == null ? 1 : quantity,
                Instant.now(), correlationId);
    }

    /**
     * Наследие этапов 3-7 (v1: без productId/quantity). Consumer принимает
     * диапазон [1, current] — старые сообщения обрабатываются так же,
     * как текущие (backward compatibility, этап 8D).
     */
    public static PaymentCompletedEvent forPayment(UUID paymentId, UUID orderId,
                                                   BigDecimal amount, String correlationId) {
        return new PaymentCompletedEvent(UUID.randomUUID(), 1,
                paymentId, orderId, amount, null, null,
                Instant.now(), correlationId);
    }
}
