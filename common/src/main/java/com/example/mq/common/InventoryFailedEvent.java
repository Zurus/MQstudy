package com.example.mq.common;

import com.example.mq.common.EventEnvelopeCodec.HasEventMeta;

import java.time.Instant;
import java.util.UUID;

/**
 * Доменное событие «резерв товара не удалось» (производитель —
 * inventory-service; потребитель — order-service: КОМПЕНСИРУЮЩЕЕ действие,
 * этап 8; до этапа 8 — только копия в audit-service через fanout).
 *
 * <p>Два поля «причины» (с этапом 12):
 * <ul>
 *   <li><b>reason</b> — человекочитаемый текст (legacy v1; пригоден для
 *       логов/отчётов/метрик);</li>
 *   <li><b>failureCode</b> (этап 12, ОПЦИОНАЛЬНО) — машиночитаемый код из
 *       контролируемого словаря {@link InventoryFailureReason}: enum в
 *       JSON Schema, на проводе — String.</li>
 * </ul>
 *
 * <p>Версии схемы payload'а (с этапа 12 управляются JSON Schema в
 * {@code common/contract/schemas}):
 * <ul>
 *   <li><b>v1</b> (legacy): orderId, reason (free-form) — исторический
 *       формат этапов 4-8;</li>
 *   <li><b>v2</b> (этап 12): + <b>failureCode (опционально)</b>,
 *       enum [OUT_OF_STOCK] — пример «добавили новое ОПЦИОНАЛЬНОЕ поле
 *       с enum» (backward-совместимо: OLD consumers игнорируют поле);</li>
 *   <li><b>v3</b> (этап 12): + новое значение enum (BACKORDER) — пример
 *       «добавили новое значение enum» (backward-совместимо: consumer
 *       читает код как String и реагирует генерично — компенсация не
 *       зависит от конкретной причины).</li>
 * </ul>
 */
public record InventoryFailedEvent(
        UUID eventId,
        Integer eventVersion,
        UUID orderId,
        String reason,
        String failureCode,
        Instant occurredAt,
        String correlationId) implements HasEventMeta {

    public static final int CURRENT_VERSION = 3;

    /**
     * Этап 12: канонический конструктор — человекочитаемая причина +
     * код из словаря (enum). failureCode null допустимо (поле
     * опциональное — v2-эпоха).
     */
    public static InventoryFailedEvent forOrder(UUID orderId, String reason,
                                                InventoryFailureReason failureCode,
                                                String correlationId) {
        return new InventoryFailedEvent(UUID.randomUUID(), CURRENT_VERSION, orderId, reason,
                failureCode == null ? null : failureCode.name(),
                Instant.now(), correlationId);
    }

    /**
     * Legacy v1: только человекочитаемая причина (без failureCode).
     * Сохраняется ради backward-совместимости: consumer принимает
     * диапазон версий [1, current].
     */
    public static InventoryFailedEvent forOrder(UUID orderId, String reason, String correlationId) {
        return new InventoryFailedEvent(UUID.randomUUID(), 1, orderId, reason,
                null, Instant.now(), correlationId);
    }
}
