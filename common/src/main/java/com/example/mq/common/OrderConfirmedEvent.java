package com.example.mq.common;

import com.example.mq.common.EventEnvelopeCodec.HasEventMeta;

import java.time.Instant;
import java.util.UUID;

/**
 * Доменное событие «заказ подтверждён» (производитель — order-service;
 * saga завершена успешно: PAID + товар зарезервирован -> CONFIRMED).
 *
 * <p><b>НОВЫЙ тип, этап 8D (v1)</b> — пример «добавили новый eventType»:
 * consumer'ы, запущенные ДО 8D, типа не знают — запись для них
 * UNKNOWN_EVENT_TYPE (DLQ конкретного consumer'а; данные не теряются,
 * запись в DLT). Типно-агностичные audit/notification просто копируют.
 *
 * payload минимальный (orderId): данные заказа/платежа consumer'ы берут
 * из своей БД по orderId — событие это сигнал, а не источник данных.
 */
public record OrderConfirmedEvent(
        UUID eventId,
        Integer eventVersion,
        UUID orderId,
        Instant occurredAt,
        String correlationId) implements HasEventMeta {

    public static final int CURRENT_VERSION = 1;

    public static OrderConfirmedEvent forOrder(UUID orderId, String correlationId) {
        return new OrderConfirmedEvent(UUID.randomUUID(), CURRENT_VERSION, orderId,
                Instant.now(), correlationId);
    }
}
