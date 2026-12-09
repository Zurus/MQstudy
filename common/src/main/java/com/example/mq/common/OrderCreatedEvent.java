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
 * <p>Версии схемы payload'а (этап 8D — event versioning; с этапа 12
 * управляются JSON Schema в {@code common/contract/schemas}):
 * <ul>
 *   <li><b>v1</b> (этапы 2-7): orderId, customerId, amount;</li>
 *   <li><b>v2</b> (этап 8): + productId, quantity;</li>
 *   <li><b>v3</b> (этап 8D): + <b>channel (ОПЦИОНАЛЬНО)</b> — пример
 *       backward-совместимого расширения: consumer v1/v2 читает v3 без
 *       изменений (у него просто нет поля channel, новых обязательных
 *       требований нет);</li>
 *   <li><b>v4</b> (этап 12): + <b>discountCode (ОПЦИОНАЛЬНО)</b> — ещё
 *       один backward-совместимый шаг, уже под контролем JSON Schema
 *       (схема OrderCreated-v4.json; добавление проверено на
 *       совместимость в EventSchemaRegistry).</li>
 * </ul>
 * Правила: поля только ДОБАВЛЯТЬ (опциональными) и поднимать eventVersion;
 * удалять/переименовать/менять типы — нельзя (см. README «Этап 12»).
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
        String discountCode,
        Instant occurredAt,
        String correlationId) implements HasEventMeta {

    /** Текущая версия схемы (этап 12: v4 — добавлен опциональный discountCode). */
    public static final int CURRENT_VERSION = 4;

    /** Этап 12: канонический конструктор — с товаром, channel и discountCode. */
    public static OrderCreatedEvent forOrder(UUID orderId, String customerId,
                                             BigDecimal amount, String productId,
                                             Integer quantity, String channel,
                                             String discountCode, String correlationId) {
        return new OrderCreatedEvent(UUID.randomUUID(), CURRENT_VERSION,
                orderId, customerId, amount,
                productId, quantity == null ? 1 : quantity, channel, discountCode,
                Instant.now(), correlationId);
    }

    /** Этап 8D: с товаром, количеством и channel (v4, без discountCode — поле опционально). */
    public static OrderCreatedEvent forOrder(UUID orderId, String customerId,
                                             BigDecimal amount, String productId,
                                             Integer quantity, String channel,
                                             String correlationId) {
        return forOrder(orderId, customerId, amount, productId, quantity, channel,
                null, correlationId);
    }

    /** Этап 8: с товаром и количеством (v4, без channel/discountCode — поля опциональны). */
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
                orderId, customerId, amount, null, null, null, null,
                Instant.now(), correlationId);
    }
}
