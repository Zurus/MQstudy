package com.example.mq.common;

import com.example.mq.common.EventEnvelopeCodec.HasEventMeta;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/**
 * Доменное событие «заказ создан» (производитель — order-service,
 * потребители — payment-service, inventory-service (Kafka-режим, этап 8)).
 *
 * correlationId — сквозной идентификатор сценария: берётся из заголовка
 * X-Correlation-Id входящего HTTP-запроса или генерируется, если заголовка нет.
 *
 * productId/quantity (этап 8, saga): заказ — это заказ КОНКРЕТНОГО товара;
 * payment-service переносит эти поля в PaymentCompleted, по ним
 * inventory-service резервирует товар.
 *
 * <p>Версии схемы payload'а (этап 8D — event versioning):
 * <ul>
 *   <li><b>v1</b> (этапы 2-7): orderId, customerId, amount;</li>
 *   <li><b>v2</b> (этап 8): + productId, quantity;</li>
 *   <li><b>v3</b> (этап 8D): + <b>channel (ОПЦИОНАЛЬНО)</b> — пример
 *       backward-совместимого расширения: consumer v1/v2 читает v3 без
 *       изменений (у него просто нет поля channel, новых обязательных
 *       требований нет).</li>
 * </ul>
 * Правила: поля только ДОБАВЛЯТЬ (опциональными) и поднимать eventVersion;
 * удалять/переименовать/менять типы — нельзя (см. README «Этап 8D»).
 */
public record OrderCreatedEvent(
        UUID eventId,
        Integer eventVersion,
        UUID orderId,
        String customerId,
        BigDecimal amount,
        String productId,
        Integer quantity,
        String channel,
        Instant occurredAt,
        String correlationId) implements HasEventMeta {

    /** Текущая версия схемы (этап 8D: v3 — добавлен опциональный channel). */
    public static final int CURRENT_VERSION = 3;

    /** Этап 8D: канонический конструктор — с товаром, количеством и channel. */
    public static OrderCreatedEvent forOrder(UUID orderId, String customerId,
                                             BigDecimal amount, String productId,
                                             Integer quantity, String channel,
                                             String correlationId) {
        return new OrderCreatedEvent(UUID.randomUUID(), CURRENT_VERSION,
                orderId, customerId, amount,
                productId, quantity == null ? 1 : quantity, channel,
                Instant.now(), correlationId);
    }

    /** Этап 8: с товаром и количеством (v3, без channel — поле опционально). */
    public static OrderCreatedEvent forOrder(UUID orderId, String customerId,
                                             BigDecimal amount, String productId,
                                             Integer quantity, String correlationId) {
        return forOrder(orderId, customerId, amount, productId, quantity, null, correlationId);
    }

    /**
     * Наследие этапов 2-7 (v1: без productId/quantity). Сохраняется как
     * фабрика «старого» формата: consumer принимает диапазон версий
     * [1, current], поэтому старые сообщения обрабатываются так же,
     * как текущие (backward compatibility, этап 8D).
     */
    public static OrderCreatedEvent forOrder(UUID orderId, String customerId,
                                             BigDecimal amount, String correlationId) {
        return new OrderCreatedEvent(UUID.randomUUID(), 1,
                orderId, customerId, amount, null, null, null,
                Instant.now(), correlationId);
    }
}
