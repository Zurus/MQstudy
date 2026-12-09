package com.example.mq.common;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Тест контракта КОНВЕРТА событий (этап 8D) — EventEnvelopeCodec:
 *
 * <ul>
 *   <li>producer публикует ожидаемую структуру: eventId/eventType/
 *       eventVersion/occurredAt/correlationId/payload, данные — внутри
 *       payload (contract test «producer publishes expected structure»);</li>
 *   <li>consumer читает ТЕКУЩУЮ версию (v3, с channel);</li>
 *   <li>consumer читает ПРЕДЫДУЩУЮ версию (v2 без channel, v1 без товара)
 *       — backward compatibility через диапазон [oldest, current];</li>
 *   <li>consumer читает плоский legacy-JSON (5-8C) — сообщения «до» 8D
 *       в топиках/DLQ остаются читаемыми;</li>
 *   <li>несовместимая версия определяется по {@link EventContracts}
 *       (pipeline отправляет её в DLQ — покрыто KafkaConsumerPipelineTest);</li>
 *   <li>нарушения контракта конверта (нет eventId/occurredAt, eventType
 *       не совпадает с заголовком) отклоняются validateEnvelope.</li>
 * </ul>
 */
class EventEnvelopeCodecTest {

    private final ObjectMapper mapper = EventEnvelopeCodec.defaultMapper();
    private final EventEnvelopeCodec codec = new EventEnvelopeCodec(mapper);

    private static final UUID ORDER_ID = UUID.fromString("11111111-1111-1111-1111-111111111111");

    // ==================== ПРОДЮСЕР ====================

    @Test
    void encode_producesExpectedEnvelopeStructure() throws Exception {
        // contract test: producer публикует ожидаемую структуру конверта
        // (этап 12: текущая версия OrderCreated — v4)
        OrderCreatedEvent v4 = OrderCreatedEvent.forOrder(
                ORDER_ID, "customer-1", new BigDecimal("123.45"),
                "product-1", 2, "web", "corr-42");

        String json = codec.encode("OrderCreated", v4);
        JsonNode env = mapper.readTree(json);

        // все 6 полей конверта — на месте и названы ожидаемо
        assertThat(env.fieldNames()).toIterable()
                .containsExactlyInAnyOrder("eventId", "eventType", "eventVersion",
                        "occurredAt", "correlationId", "payload");
        assertThat(env.get("eventId").asText()).isEqualTo(v4.eventId().toString());
        assertThat(env.get("eventType").asText()).isEqualTo("OrderCreated");
        assertThat(env.get("eventVersion").asInt()).isEqualTo(4); // версия схемы v4 (этап 12)
        assertThat(env.get("occurredAt").asText()).isEqualTo(v4.occurredAt().toString());
        assertThat(env.get("correlationId").asText()).isEqualTo("corr-42");

        // данные — ВНУТРИ payload (схема события не смешана с конвертом)
        JsonNode payload = env.get("payload");
        assertThat(payload.isObject()).isTrue();
        assertThat(payload.has("orderId")).isTrue();
        assertThat(payload.get("orderId").asText()).isEqualTo(ORDER_ID.toString());
        assertThat(payload.get("amount").isNumber()).isTrue();
        assertThat(payload.get("channel").asText()).isEqualTo("web");
        // этап 12: опциональное поле со значением null — отсутствует в JSON
        assertThat(payload.has("discountCode")).isFalse();
        // мета-поля не продублированы в payload
        assertThat(payload.has("eventId")).isFalse();
        assertThat(payload.has("eventVersion")).isFalse();

        // обратное преобразование: конверт -> событие текущей схемы
        EventEnvelope decoded = codec.decode(json, "OrderCreated");
        OrderCreatedEvent back = codec.toEvent(decoded, OrderCreatedEvent.class);
        assertThat(back).isEqualTo(v4);
    }

    @Test
    void encode_v1Event_carriesVersionOne() throws Exception {
        // «старый» producer: фабрика v1 публикует eventVersion=1
        OrderCreatedEvent v1 = OrderCreatedEvent.forOrder(
                ORDER_ID, "customer-old", new BigDecimal("10.00"), "corr-old");
        JsonNode env = mapper.readTree(codec.encode("OrderCreated", v1));
        assertThat(env.get("eventVersion").asInt()).isEqualTo(1);
        // этап 12: опциональные null-поля (productId/channel) — ОТСУТСТВУЮТ
        // из JSON (не "поле": null); consumer нормализует обратным образом
        assertThat(env.get("payload").has("productId")).isFalse();
        assertThat(env.get("payload").has("channel")).isFalse();
    }

    // ==================== ЭТАП 12: producer-side контракт (JSON Schema) ====================

    /**
     * Codec с реестром JSON Schema (этап 12) — ровно как в сервисах:
     * KafkaOrderEventPublisher/KafkaPaymentEventPublisher/KafkaInventoryEventPublisher
     * передают EventSchemaRegistry.defaultRegistry().
     */
    private EventEnvelopeCodec codecWithRegistry() {
        return new EventEnvelopeCodec(mapper,
                com.example.mq.common.contract.EventSchemaRegistry.defaultRegistry());
    }

    @Test
    void encode_withSchemaRegistry_validCurrentVersion_published() throws Exception {
        // contract test: producer публикует ВАЛИДНОЕ событие (текущая версия
        // v4 c новым опциональным discountCode) — payload проходит JSON
        // Schema СВОЕЙ версии ДО отправки в топик
        OrderCreatedEvent v4 = OrderCreatedEvent.forOrder(
                ORDER_ID, "customer-1", new BigDecimal("123.45"),
                "product-1", 2, "web", "SAVE10", "corr-42");
        String json = codecWithRegistry().encode("OrderCreated", v4);

        JsonNode env = mapper.readTree(json);
        assertThat(env.get("eventVersion").asInt()).isEqualTo(4);
        assertThat(env.get("payload").get("discountCode").asText()).isEqualTo("SAVE10");
        // consumer читает то же самое: decode + toEvent
        OrderCreatedEvent back = codec.toEvent(codec.decode(json, "OrderCreated"),
                OrderCreatedEvent.class);
        assertThat(back).isEqualTo(v4);
    }

    @Test
    void encode_withSchemaRegistry_missingRequiredField_rejected() {
        // producer ОТКЛОНЯЕТ несовместимое событие (reject до публикации):
        // v4 требует orderId, а его нет — InvalidEventException, в топик
        // событие не попадёт
        OrderCreatedEvent broken = new OrderCreatedEvent(UUID.randomUUID(), 4, null,
                "c1", new BigDecimal("1.00"), "p1", 1, null, null,
                java.time.Instant.now(), "x");
        assertThatThrownBy(() -> codecWithRegistry().encode("OrderCreated", broken))
                .isInstanceOf(EventEnvelopeCodec.InvalidEventException.class)
                .hasMessageContaining("orderId");
    }

    @Test
    void encode_withSchemaRegistry_enumValueOutsideVocabulary_rejected() {
        // producer отклоняет событие со значением вне словаря enum (v3:
        // OUT_OF_STOCK/BACKORDER) — свободный текст в failureCode не
        // пройдёт новую схему
        com.example.mq.common.InventoryFailedEvent broken =
                new com.example.mq.common.InventoryFailedEvent(
                        UUID.randomUUID(), 3, UUID.randomUUID(), "some text",
                        "NOT_IN_ENUM", java.time.Instant.now(), "x");
        assertThatThrownBy(() -> codecWithRegistry().encode("InventoryFailed", broken))
                .isInstanceOf(EventEnvelopeCodec.InvalidEventException.class)
                .hasMessageContaining("failureCode");
    }

    @Test
    void encode_withSchemaRegistry_previousVersionStaleProducersStillPublish() throws Exception {
        // «старый» producer (v2, без channel/discountCode) остаётся
        // совместимым: его payload проходит схему v2 — backward
        // compatibility проверяется и на стороне producer'а
        OrderCreatedEvent v2 = new OrderCreatedEvent(UUID.randomUUID(), 2,
                ORDER_ID, "c1", new BigDecimal("5.00"), "p1", 1, null, null,
                java.time.Instant.now(), "x");
        String json = codecWithRegistry().encode("OrderCreated", v2);
        JsonNode env = mapper.readTree(json);
        assertThat(env.get("eventVersion").asInt()).isEqualTo(2);
        assertThat(env.get("payload").has("channel")).isFalse(); // null-поля отсутствуют
    }

    // ==================== КОНСЬЮМЕР: текущая и предыдущие версии ====================

    @Test
    void decode_currentVersion_v4_withChannel() throws Exception {
        // этап 12: текущая версия OrderCreated — v4 (+ опциональный discountCode)
        OrderCreatedEvent v4 = OrderCreatedEvent.forOrder(
                ORDER_ID, "customer-1", new BigDecimal("123.45"),
                "product-1", 2, "web", "corr-42");
        String json = codec.encode("OrderCreated", v4);

        EventEnvelope env = codec.decode(json, "OrderCreated");
        assertThat(env.legacy()).isFalse();
        assertThat(env.eventVersion()).isEqualTo(4);
        assertThat(EventContracts.versionStatus(env.eventType(), env.eventVersion()))
                .isEqualTo(EventContracts.VersionStatus.SUPPORTED);

        OrderCreatedEvent back = codec.toEvent(env, OrderCreatedEvent.class);
        assertThat(back).isEqualTo(v4);
    }

    @Test
    void decode_previousVersion_v2_withoutChannel_isReadable()  throws Exception {
        // consumer читает предыдущую версию: v2 без channel
        String json = "{\"eventId\":\"" + UUID.randomUUID() + "\",\"eventType\":\"OrderCreated\","
                + "\"eventVersion\":2,\"occurredAt\":\"2026-12-05T10:00:00Z\","
                + "\"correlationId\":\"c\","
                + "\"payload\":{\"orderId\":\"" + ORDER_ID + "\",\"customerId\":\"c1\","
                + "\"amount\":100.00,\"productId\":\"product-1\",\"quantity\":1}}";

        EventEnvelope env = codec.decode(json, "OrderCreated");
        assertThat(EventContracts.versionStatus(env.eventType(), env.eventVersion()))
                .isEqualTo(EventContracts.VersionStatus.SUPPORTED);

        OrderCreatedEvent back = codec.toEvent(env, OrderCreatedEvent.class);
        assertThat(back.eventVersion()).isEqualTo(2);
        assertThat(back.channel()).isNull(); // опционального поля v2 в v1-схемы нет
        assertThat(back.quantity()).isEqualTo(1);
    }

    @Test
    void decode_oldestVersion_v1_isReadable()  throws Exception {
        // consumer читает старейшую версию: v1 без товара
        String json = "{\"eventId\":\"" + UUID.randomUUID() + "\",\"eventType\":\"OrderCreated\","
                + "\"eventVersion\":1,\"occurredAt\":\"2026-12-05T10:00:00Z\","
                + "\"payload\":{\"orderId\":\"" + ORDER_ID + "\",\"customerId\":\"c1\","
                + "\"amount\":50.00}}";

        EventEnvelope env = codec.decode(json, "OrderCreated");
        assertThat(EventContracts.versionStatus(env.eventType(), env.eventVersion()))
                .isEqualTo(EventContracts.VersionStatus.SUPPORTED);

        OrderCreatedEvent back = codec.toEvent(env, OrderCreatedEvent.class);
        assertThat(back.eventVersion()).isEqualTo(1);
        assertThat(back.productId()).isNull();
        assertThat(back.quantity()).isNull();
        assertThat(back.channel()).isNull();
    }

    @Test
    void decode_legacyFlatJson_before8d_isReadable()  throws Exception {
        // плоский JSON эпохи 5-8C: без payload, без eventVersion,
        // поля в теле — сообщения «до» 8D (в топиках/DLQ) остаются читаемыми
        String json = "{\"eventId\":\"" + UUID.randomUUID() + "\",\"eventType\":\"OrderCreated\","
                + "\"orderId\":\"" + ORDER_ID + "\",\"customerId\":\"c1\",\"amount\":70.00,"
                + "\"productId\":\"product-1\",\"quantity\":1,"
                + "\"occurredAt\":\"2026-12-05T09:00:00Z\",\"correlationId\":\"corr-l\"}";

        EventEnvelope env = codec.decode(json, "OrderCreated");
        assertThat(env.legacy()).isTrue();
        assertThat(env.payload().get("orderId").asText()).isEqualTo(ORDER_ID.toString());
        // version не был — effectiveVersion = старейшая поддерживаемая
        assertThat(env.effectiveVersion()).isEqualTo(1);
        assertThat(EventContracts.versionStatus(env.eventType(), env.eventVersion()))
                .isEqualTo(EventContracts.VersionStatus.SUPPORTED);

        OrderCreatedEvent back = codec.toEvent(env, OrderCreatedEvent.class);
        assertThat(back.eventId()).isEqualTo(env.eventId());
        assertThat(back.orderId()).isEqualTo(ORDER_ID);
        assertThat(back.quantity()).isEqualTo(1);
    }

    // ==================== КОНСЬЮМЕР: несовместимая версия ====================

    @Test
    void unknownVersion_isDetectedAsUnsupported() {
        // consumer НЕ понимает v99: status UNSUPPORTED -> pipeline в DLQ
        // (UNSUPPORTED_EVENT_VERSION) — reject, а не «тихая игнорация»
        String json = "{\"eventId\":\"" + UUID.randomUUID() + "\",\"eventType\":\"OrderCreated\","
                + "\"eventVersion\":99,\"occurredAt\":\"2026-12-05T10:00:00Z\","
                + "\"payload\":{\"orderId\":\"" + ORDER_ID + "\"}}";

        EventEnvelope env = codec.decode(json, "OrderCreated");
        assertThat(EventContracts.versionStatus(env.eventType(), env.eventVersion()))
                .isEqualTo(EventContracts.VersionStatus.UNSUPPORTED);
    }

    @Test
    void versionBelowOldest_isDetectedAsUnsupported() {
        String json = "{\"eventId\":\"" + UUID.randomUUID() + "\",\"eventType\":\"OrderCreated\","
                + "\"eventVersion\":0,\"occurredAt\":\"2026-12-05T10:00:00Z\","
                + "\"payload\":{}}";

        EventEnvelope env = codec.decode(json, "OrderCreated");
        assertThat(EventContracts.versionStatus(env.eventType(), env.eventVersion()))
                .isEqualTo(EventContracts.VersionStatus.UNSUPPORTED);
    }

    // ==================== КОНТРАКТ КОНВЕРТА ====================

    @Test
    void validateEnvelope_validEnvelope_passes() throws Exception {
        OrderCreatedEvent v3 = OrderCreatedEvent.forOrder(
                ORDER_ID, "customer-1", new BigDecimal("1.00"), "c1");
        EventEnvelope env = codec.decode(codec.encode("OrderCreated", v3), "OrderCreated");
        assertThat(EventEnvelopeCodec.validateEnvelope(env, "OrderCreated")).isNull();
    }

    @Test
    void validateEnvelope_missingEventId_fails() {
        String json = "{\"eventType\":\"OrderCreated\",\"eventVersion\":3,"
                + "\"occurredAt\":\"2026-12-05T10:00:00Z\",\"payload\":{}}";
        EventEnvelope env = codec.decode(json, "OrderCreated");
        String error = EventEnvelopeCodec.validateEnvelope(env, "OrderCreated");
        assertThat(error).isNotNull().contains("eventId");
    }

    @Test
    void validateEnvelope_missingOccurredAt_fails() {
        String json = "{\"eventId\":\"" + UUID.randomUUID() + "\",\"eventType\":\"OrderCreated\","
                + "\"eventVersion\":3,\"payload\":{}}";
        EventEnvelope env = codec.decode(json, "OrderCreated");
        String error = EventEnvelopeCodec.validateEnvelope(env, "OrderCreated");
        assertThat(error).isNotNull().contains("occurredAt");
    }

    @Test
    void validateEnvelope_typeMismatchWithHeader_fails() {
        // тело говорит OrderPaid, заголовок x-event-type — OrderCreated
        String json = "{\"eventId\":\"" + UUID.randomUUID() + "\",\"eventType\":\"OrderPaid\","
                + "\"eventVersion\":1,\"occurredAt\":\"2026-12-05T10:00:00Z\",\"payload\":{}}";
        EventEnvelope env = codec.decode(json, "OrderCreated");
        String error = EventEnvelopeCodec.validateEnvelope(env, "OrderCreated");
        assertThat(error).isNotNull().contains("mismatch");
    }

    @Test
    void validateEnvelope_legacyWithoutVersion_passes() {
        // legacy без eventVersion — контракт конверта соблюдён
        // (версия = старейшая, это не нарушение)
        String json = "{\"eventId\":\"" + UUID.randomUUID() + "\",\"eventType\":\"OrderCreated\","
                + "\"orderId\":\"" + ORDER_ID + "\",\"occurredAt\":\"2026-12-05T09:00:00Z\"}";
        EventEnvelope env = codec.decode(json, "OrderCreated");
        assertThat(EventEnvelopeCodec.validateEnvelope(env, "OrderCreated")).isNull();
    }

    @Test
    void decode_notJson_throwsInvalidEvent() {
        assertThatThrownBy(() -> codec.decode("{broken", "OrderCreated"))
                .isInstanceOf(EventEnvelopeCodec.InvalidEventException.class);
    }

    @Test
    void decode_payloadNotObject_throwsInvalidEvent() {
        String json = "{\"eventId\":\"" + UUID.randomUUID() + "\",\"eventType\":\"OrderCreated\","
                + "\"eventVersion\":3,\"occurredAt\":\"2026-12-05T10:00:00Z\","
                + "\"payload\":[1,2,3]}";
        assertThatThrownBy(() -> codec.decode(json, "OrderCreated"))
                .isInstanceOf(EventEnvelopeCodec.InvalidEventException.class)
                .hasMessageContaining("payload");
    }

    @Test
    void decode_eventTypeMissingFromBody_fallsBackToHeader() {
        // eventType не в теле — берём из заголовка x-event-type
        String json = "{\"eventId\":\"" + UUID.randomUUID() + "\",\"eventVersion\":3,"
                + "\"occurredAt\":\"2026-12-05T10:00:00Z\","
                + "\"payload\":{\"orderId\":\"" + ORDER_ID + "\"}}";
        EventEnvelope env = codec.decode(json, "OrderCreated");
        assertThat(env.eventType()).isEqualTo("OrderCreated");
        // а если и заголовка нет — нарушение контракта
        EventEnvelope noHeader = codec.decode(json, "");
        assertThat(EventEnvelopeCodec.validateEnvelope(noHeader, "OrderCreated")).isNotNull();
    }
}
