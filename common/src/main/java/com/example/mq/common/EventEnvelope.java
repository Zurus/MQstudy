package com.example.mq.common;

import com.fasterxml.jackson.databind.JsonNode;

import java.time.Instant;
import java.util.UUID;

/**
 * Общая обёртка (конверт) событий, этап 8D.
 *
 * <p>Два формата записей в топиках:
 *
 * <p>«Плоский» (legacy, то, что публиковали этапы 5-8C): поля конверта и
 * данных в одном объекте. Для такого JSON {@code payload} = всё тело и
 * {@code legacy() == true} (поля уже внутри тела, дублировать их в отдельный
 * объект нельзя — это изменило бы читаемый формат).
 *
 * <p>«Конверт» (envelope, целевой формат с этапа 8D):
 * <pre>
 * {
 *   "eventId":        "...",   // UUID, idempotency key (этап 6)
 *   "eventType":      "OrderCreated",
 *   "eventVersion":   3,        // версия СХЕМЫ payload'а (не eventId!)
 *   "occurredAt":     "2026-12-05T12:00:00Z",
 *   "correlationId":  "saga-1", // опционально
 *   "payload": { ...поля-данные... }
 * }
 * </pre>
 *
 * <p>{@code payload} — {@link JsonNode}: структура payload'а зависит от
 * {@code (eventType, eventVersion)} (карта eventType -> класс). Преобразование
 * в конкретный класс делает {@code EventEnvelopeCodec.toEvent()} — consumer
 * НЕ парсит JSON «вслепую» во внутренний класс.
 *
 * <p>Правила совместимости (см. {@link EventContracts} и README, этап 8D):
 * <ul>
 *   <li>обязательны: {@code eventId}, {@code eventType}, {@code occurredAt},
 *       объект {@code payload}; {@code eventVersion} обязателен в конвертном
 *       формате; в плоском его отсутствие = старейшая поддерживаемая версия;</li>
 *   <li>опциональны: {@code correlationId} (может отсутствовать у старых
 *       записей), поля payload'а, добавленные в НОВЫХ версиях;</li>
 *   <li>consumer принимает диапазон версий [oldest, current] и отклоняет
 *       (DLQ, UNSUPPORTED_EVENT_VERSION) всё остальное — молча «не понимать»
 *       схему нельзя.</li>
 * </ul>
 */
public record EventEnvelope(
        UUID eventId,
        String eventType,
        Integer eventVersion,
        Instant occurredAt,
        String correlationId,
        JsonNode payload,
        boolean legacy) {

    /**
     * Версия схемы payload'а, с которой consumer работает:
     * явная {@code eventVersion} или старейшая поддерживаемая версия типа
     * (записи эпохи 5-8C без поля eventVersion считаются старейшей).
     */
    public int effectiveVersion() {
        if (eventVersion != null) {
            return eventVersion;
        }
        var contract = EventContracts.contractOf(eventType);
        if (contract == null) {
            return -1; // неизвестный тип — версия не определена
        }
        return contract.oldestVersion();
    }

    /**
     * true для записей формата «v1» (плоский JSON эпохи 5-8C: поля в теле,
     * нет вложенного payload). У таких записей payload = всё тело.
     */
    public boolean legacy() {
        return legacy;
    }
}
