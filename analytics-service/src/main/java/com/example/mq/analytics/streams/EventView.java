package com.example.mq.analytics.streams;

import com.example.mq.common.KafkaConstants;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.format.DateTimeParseException;

/**
 * Нормализованный «вид» входящего события для агрегаций (этап 16).
 *
 * <p>Разбирает ОБОИХ формата, которые умеет {@link com.example.mq.common.EventEnvelopeCodec}:
 * конверт ({@code eventType} + {@code occurredAt} в корне, данные в
 * {@code payload}) и старый плоский JSON (поля в теле, без конверта —
 * сообщения «до этапа 8D», которые могут оказаться в топике при replay).
 *
 * <p>Только то, что нужно статистике:
 * <ul>
 *   <li>{@code eventType} + {@code status} (для order-status-counts);</li>
 *   <li>{@code productId} (ключ товарных агрегаций и late-проверки);</li>
 *   <li>{@code amount} (для сумм);</li>
 *   <li>{@code eventTimeMs} — event time из {@code occurredAt} (watermark,
 *       late-проверка, оконные агрегаты, e2e-latency);</li>
 *   <li>{@code originalJson} — исходное сообщение для late-топика
 *       (дальше можно разбирать без потерь).</li>
 * </ul>
 *
 * <p>Разбор НЕ бросает исключений: битое событие превращается в
 * {@code eventType=UNKNOWN} и учитывается только в input-метриках —
 * агрегации не «сыплются» из-за одного кривого сообщения (такие сообщения
 * в полноценном сервисе уходили бы в DLT, как на этапе 8).
 */
public record EventView(String orderId, String eventType, String status, String productId,
                        BigDecimal amount, long eventTimeMs, String originalJson, boolean late) {

    public static final String TYPE_UNKNOWN = "UNKNOWN";

    /**
     * Разбирает входящий JSON. {@code key} — ключ записи (orderId),
     * используется как fallback, если payload orderId не несёт.
     */
    public static EventView parse(String key, String json, ObjectMapper mapper) {
        ObjectNode root;
        try {
            JsonNode node = mapper.readTree(json);
            if (node == null || !node.isObject()) {
                return unknown(key, json);
            }
            root = (ObjectNode) node;
        } catch (Exception e) {
            return unknown(key, json);
        }

        String eventType = root.path("eventType").asText(null);
        JsonNode body = root;
        JsonNode payload = root.path("payload");
        if (payload.isObject()) {
            body = payload;
        }
        if (eventType == null || eventType.isBlank()) {
            eventType = inferType(body);
        }

        String orderId = body.path("orderId").asText(key);
        String productId = body.path("productId").asText(null);

        BigDecimal amount = null;
        JsonNode amt = body.path("amount");
        if (amt.isNumber() || amt.isTextual()) {
            try {
                amount = new BigDecimal(amt.asText());
            } catch (NumberFormatException ignore) {
                // некорректный amount -> null (в суммы не попадает)
            }
        }

        String occurredAt = root.path("occurredAt").asText(null);
        if (occurredAt == null) {
            occurredAt = body.path("occurredAt").asText(null);
        }

        return new EventView(orderId, eventType, statusOf(eventType), productId, amount,
                parseEpochMillis(occurredAt), json, false);
    }

    private static EventView unknown(String key, String json) {
        return new EventView(key, TYPE_UNKNOWN, null, null, null, 0L, json, false);
    }

    /**
     * Heuristic для старых «плоских» событий, где конвертного eventType нет:
     * paymentId -> платёж, orderId+customerId -> создание заказа,
     * просто orderId -> «какой-то заказ». Для учебного сервиса этого достаточно.
     */
    private static String inferType(JsonNode body) {
        if (body.has("paymentId")) {
            return KafkaConstants.EVENT_PAYMENT_COMPLETED;
        }
        if (body.has("orderId") && body.has("customerId")) {
            return KafkaConstants.EVENT_ORDER_CREATED;
        }
        if (body.has("orderId")) {
            return TYPE_UNKNOWN;
        }
        return TYPE_UNKNOWN;
    }

    /** Статус заказа, который учитывается в order-status-counts. */
    public static String statusOf(String eventType) {
        if (eventType == null) {
            return null;
        }
        return switch (eventType) {
            case "OrderCreated" -> "CREATED";
            case "OrderPaid" -> "PAID";
            case "OrderCancelled" -> "CANCELLED";
            case "OrderConfirmed" -> "CONFIRMED";
            case "OrderFailed" -> "FAILED";
            default -> null;
        };
    }

    private static long parseEpochMillis(String iso) {
        if (iso == null || iso.isBlank()) {
            return 0L;
        }
        try {
            return Instant.parse(iso).toEpochMilli();
        } catch (DateTimeParseException e) {
            return 0L;
        }
    }

    /** Та же копия с флагом «опоздало» (после late-проверки). */
    public EventView withLate(boolean late) {
        return new EventView(orderId, eventType, status, productId, amount,
                eventTimeMs, originalJson, late);
    }

    /** Event time (мс) из occurredAt; 0 — неизвестен (record-компонент). */
}
