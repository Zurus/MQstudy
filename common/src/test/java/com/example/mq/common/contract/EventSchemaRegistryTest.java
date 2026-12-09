package com.example.mq.common.contract;

import com.example.mq.common.EventContracts;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Unit-тесты этапа 12 (управление контрактами событий):
 *
 * <ul>
 *   <li>текущая версия события валидна;</li>
 *   <li>предыдущие версии читаются (валидны по СВОИМ схемам);</li>
 *   <li>новое опциональное поле не ломает consumer (backward-совместимо);</li>
 *   <li>новое значение enum — backward-совместимо;</li>
 *   <li>несовместимые изменения (смена типа, удаление поля, новое
 *       обязательное, сужение enum) ОТКЛОНЯЮТСЯ;</li>
 *   <li>битый payload (тип/enum вне словаря) — нарушения валидации
 *       (на стороне consumer'а это SCHEMA_VIOLATION -> DLT).</li>
 * </ul>
 *
 * <p>Реестр — со схем из classpath (contract/schemas/*.json), т.е. те же
 * схемы, что используют KafkaConsumerPipeline и EventEnvelopeCodec.
 */
class EventSchemaRegistryTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private final EventSchemaRegistry registry = EventSchemaRegistry.defaultRegistry();

    // ==================== ЗАГРУЗКА / ПОИСК ====================

    @Test
    void bundledSchemas_loadedForManagedEvents() {
        // OrderCreated: v1..v4; InventoryFailed: v1..v3 (этап 12)
        assertThat(registry.versions("OrderCreated")).containsExactly(1, 2, 3, 4);
        assertThat(registry.versions("InventoryFailed")).containsExactly(1, 2, 3);
        assertThat(registry.latestVersion("OrderCreated").orElse(0)).isEqualTo(4);
        // версии схем совпадают с диапазонами EventContracts (consumer'ы)
        assertThat(registry.latestVersion("OrderCreated").orElse(0))
                .isEqualTo(EventContracts.ORDER_CREATED.currentVersion());
        assertThat(registry.latestVersion("InventoryFailed").orElse(0))
                .isEqualTo(EventContracts.INVENTORY_FAILED.currentVersion());
        // тип без схем — валидация не включается (просто пропускается)
        assertThat(registry.hasSchema("PaymentCompleted", 2)).isFalse();
        assertThat(registry.validatePayload("PaymentCompleted", 2, MAPPER.createObjectNode()))
                .isEmpty();
    }

    // ==================== ТЕКУЩАЯ ВЕРСИЯ ВАЛИДНА ====================

    @Test
    void currentVersion_OrderCreated_v4_isValid() throws Exception {
        JsonNode payload = MAPPER.readTree(
                "{\"orderId\":\"" + UUID.randomUUID() + "\",\"customerId\":\"c-1\","
                        + "\"amount\":123.45,\"productId\":\"p-1\",\"quantity\":1,"
                        + "\"channel\":\"web\",\"discountCode\":\"SAVE10\"}");
        assertThat(registry.validatePayload("OrderCreated", 4, payload)).isEmpty();
        // discountCode опционален: v4 без него тоже валидна
        payload = MAPPER.readTree(
                "{\"orderId\":\"" + UUID.randomUUID() + "\",\"customerId\":\"c-1\","
                        + "\"amount\":123.45,\"productId\":\"p-1\",\"quantity\":1}");
        assertThat(registry.validatePayload("OrderCreated", 4, payload)).isEmpty();
    }

    @Test
    void currentVersion_InventoryFailed_v3_isValidWithBothEnumValues() throws Exception {
        for (String code : new String[]{"OUT_OF_STOCK", "BACKORDER"}) {
            JsonNode payload = MAPPER.readTree(
                    "{\"orderId\":\"" + UUID.randomUUID() + "\",\"reason\":\"simulator\","
                            + "\"failureCode\":\"" + code + "\"}");
            assertThat(registry.validatePayload("InventoryFailed", 3, payload))
                    .as("failureCode=%s", code).isEmpty();
        }
    }

    // ==================== ПРЕДЫДУЩИЕ ВЕРСИИ ЧИТАЮТСЯ ====================

    @Test
    void previousVersions_OrderCreated_v1_v2_v3_areReadable() throws Exception {
        String orderId = UUID.randomUUID().toString();
        // v1: только orderId/customerId/amount
        JsonNode v1 = MAPPER.readTree(
                "{\"orderId\":\"" + orderId + "\",\"customerId\":\"c-1\",\"amount\":10.0}");
        assertThat(registry.validatePayload("OrderCreated", 1, v1)).isEmpty();
        // v2: + productId/quantity
        JsonNode v2 = MAPPER.readTree(
                "{\"orderId\":\"" + orderId + "\",\"customerId\":\"c-1\",\"amount\":10.0,"
                        + "\"productId\":\"p-1\",\"quantity\":2}");
        assertThat(registry.validatePayload("OrderCreated", 2, v2)).isEmpty();
        // v3: + channel (опционально)
        JsonNode v3 = MAPPER.readTree(
                "{\"orderId\":\"" + orderId + "\",\"customerId\":\"c-1\",\"amount\":10.0,"
                        + "\"productId\":\"p-1\",\"quantity\":2,\"channel\":\"mobile\"}");
        assertThat(registry.validatePayload("OrderCreated", 3, v3)).isEmpty();
        // v1-сообщение НЕ валидно по схеме v2 (productId/quantity обязательны) —
        // версии валидируются строго «своими» схемами
        assertThat(registry.validatePayload("OrderCreated", 2, v1))
                .as("v1 payload vs v2 schema").isNotEmpty();
    }

    @Test
    void previousVersion_InventoryFailed_v1_freeFormReason_isReadable() throws Exception {
        // legacy v1: свободный текст причины (исторические сообщения этапов 4-8)
        JsonNode v1 = MAPPER.readTree(
                "{\"orderId\":\"" + UUID.randomUUID()
                        + "\",\"reason\":\"not enough stock for p-1 (available=0, requested=5)\"}");
        assertThat(registry.validatePayload("InventoryFailed", 1, v1)).isEmpty();
        // явный null в опциональном поле == «поля нет» (legacy сериализовали null'ы)
        v1 = MAPPER.readTree(
                "{\"orderId\":\"" + UUID.randomUUID() + "\",\"reason\":\"out of stock\","
                        + "\"failureCode\":null}");
        assertThat(registry.validatePayload("InventoryFailed", 1, v1)).isEmpty();
    }

    // ==================== НОВЫЕ ОПЦИОНАЛЬНОЕ ПОЛЕ / ENUM-ЗНАЧЕНИЕ ====================

    @Test
    void optionalFieldAdded_OrderCreated_v3_to_v4_isBackwardCompatible() throws Exception {
        JsonNode v4 = registry.schemaFor("OrderCreated", 4).orElseThrow();
        CompatibilityReport report =
                registry.checkBackwardCompatible("OrderCreated", 3, v4);
        assertThat(report.isCompatible()).isTrue();
        assertThat(report.changes())
                .anyMatch(c -> c.code().equals(CompatibilityChange.OPTIONAL_ADDED)
                        && c.field().equals("discountCode") && !c.breaking());
        // «приёмка» v4 по v3 — принимается
        registry.registerSchema("OrderCreated", 99, v4);
        assertThat(registry.hasSchema("OrderCreated", 99)).isTrue();
    }

    @Test
    void enumValueAdded_InventoryFailed_v2_to_v3_isBackwardCompatible() throws Exception {
        JsonNode v3 = registry.schemaFor("InventoryFailed", 3).orElseThrow();
        CompatibilityReport report =
                registry.checkBackwardCompatible("InventoryFailed", 2, v3);
        assertThat(report.isCompatible()).isTrue();
        assertThat(report.changes())
                .anyMatch(c -> c.code().equals(CompatibilityChange.ENUM_VALUE_ADDED)
                        && c.field().equals("failureCode") && !c.breaking());
        registry.registerSchema("InventoryFailed", 99, v3);
        assertThat(registry.hasSchema("InventoryFailed", 99)).isTrue();
    }

    @Test
    void newOptionalField_doesNotBreakValidationOfOldAndNewPayloads() throws Exception {
        // «старый consumer» (схема v3) не знает discountCode, но неизвестные
        // поля для НЕГО — вопрос его кода (lenient-маппер); по СХЕМЕ v3
        // лишний ключ не нарушение (additionalProperties не запрещён)
        String orderId = UUID.randomUUID().toString();
        JsonNode v4Payload = MAPPER.readTree(
                "{\"orderId\":\"" + orderId + "\",\"customerId\":\"c-1\",\"amount\":5.0,"
                        + "\"productId\":\"p-1\",\"quantity\":1,\"discountCode\":\"SAVE10\"}");
        assertThat(registry.validatePayload("OrderCreated", 4, v4Payload)).isEmpty();
        // a) payload БЕЗ discountCode проходит и v4 (опционально)
        JsonNode without = MAPPER.readTree(
                "{\"orderId\":\"" + orderId + "\",\"customerId\":\"c-1\",\"amount\":5.0,"
                        + "\"productId\":\"p-1\",\"quantity\":1}");
        assertThat(registry.validatePayload("OrderCreated", 4, without)).isEmpty();
    }

    // ==================== НЕСОВМЕСТИМЫЕ ИЗМЕНЕНИЯ: ОТКЛОНЕНИЕ ====================

    private static JsonNode schema(String json) throws Exception {
        return MAPPER.readTree(json);
    }

    @Test
    void typeChange_amountToIsBroken_andRejected() throws Exception {        String broken = schema("""
                {"type":"object",
                 "required":["orderId","customerId","amount"],
                 "properties":{
                   "orderId":{"type":"string"},
                   "customerId":{"type":"string"},
                   "amount":{"type":"string"}}}""").toString();
        CompatibilityReport report =
                registry.checkBackwardCompatible("OrderCreated", 3, MAPPER.readTree(broken));
        assertThat(report.isCompatible()).isFalse();
        assertThat(report.breaking())
                .anyMatch(c -> c.code().equals(CompatibilityChange.TYPE_CHANGED)
                        && c.field().equals("amount"));

        // «приёмка» через registerSchema — ОТКЛОНЕНИЕ (reject)
        assertThatThrownBy(() -> registry.registerSchema("OrderCreated", 5,
                MAPPER.readTree(broken)))
                .isInstanceOf(IncompatibleSchemaException.class)
                .hasMessageContaining("TYPE_CHANGED");
        assertThat(registry.hasSchema("OrderCreated", 5)).isFalse();
    }

    @Test
    void fieldRemoval_amountGone_isBroken_andRejected() throws Exception {
        // удаление обязательного amount: у старого consumer'а там null,
        // где раньше была сумма.
        String broken = schema("""
                {"type":"object",
                 "required":["orderId","customerId"],
                 "properties":{
                   "orderId":{"type":"string"},
                   "customerId":{"type":"string"}}}""").toString();
        assertThatThrownBy(() -> registry.registerSchema("OrderCreated", 5,
                MAPPER.readTree(broken)))
                .isInstanceOf(IncompatibleSchemaException.class)
                .hasMessageContaining("FIELD_REMOVED");
        assertThat(registry.hasSchema("OrderCreated", 5)).isFalse();
    }

    @Test
    void newRequiredField_discountCodeBecomesRequired_isBroken_andRejected() throws Exception {
        // discountCode стал ОБЯЗАТЕЛЬНЫМ: старые сообщения его не содержат,
        // новый consumer не сможет их прочитать.
        JsonNode v4 = registry.schemaFor("OrderCreated", 4).orElseThrow();
        ((com.fasterxml.jackson.databind.node.ObjectNode) v4)
                .putArray("required").add("discountCode");
        assertThatThrownBy(() -> registry.registerSchema("OrderCreated", 5, v4))
                .isInstanceOf(IncompatibleSchemaException.class)
                .hasMessageContaining("REQUIRED_ADDED");
        assertThat(registry.hasSchema("OrderCreated", 5)).isFalse();
    }

    @Test
    void enumValueRemoved_backorderGone_isBroken_andRejected() throws Exception {
        // из enum убрали BACKORDER: v3-сообщения с BACKORDER не пройдут
        // новую схему.
        JsonNode broken = schema("""
                {"type":"object",
                 "required":["orderId","reason"],
                 "properties":{
                   "orderId":{"type":"string"},
                   "reason":{"type":"string"},
                   "failureCode":{"type":"string","enum":["OUT_OF_STOCK"]}}}""");
        assertThatThrownBy(() -> registry.registerSchema("InventoryFailed", 4, broken))
                .isInstanceOf(IncompatibleSchemaException.class)
                .hasMessageContaining("ENUM_VALUE_REMOVED");
        assertThat(registry.hasSchema("InventoryFailed", 4)).isFalse();
    }

    @Test
    void freeFormToEnum_isConstraintTightening_andBroken() throws Exception {
        // reason: свободный текст -> enum: исторические значения
        // ("not enough stock for p-1...") не пройдут новую валидацию.
        JsonNode broken = schema("""
                {"type":"object",
                 "required":["orderId","reason"],
                 "properties":{
                   "orderId":{"type":"string"},
                   "reason":{"type":"string","enum":["OUT_OF_STOCK"]}}}""");
        CompatibilityReport report =
                registry.checkBackwardCompatible("InventoryFailed", 1, broken);
        assertThat(report.isCompatible()).isFalse();
        assertThat(report.breaking())
                .anyMatch(c -> c.code().equals(CompatibilityChange.CONSTRAINT_TIGHTENED)
                        && c.field().equals("reason"));
    }

    // ==================== НЕВАЛИДНЫЙ PAYLOAD (CONSUMER: -> DLT) ====================

    @Test
    void invalidPayload_typeViolation_isReported() throws Exception {
        // «amount как строка» — след несовместимого изменения producer'а
        JsonNode payload = MAPPER.readTree(
                "{\"orderId\":\"" + UUID.randomUUID() + "\",\"customerId\":\"c-1\","
                        + "\"amount\":\"123.45\",\"productId\":\"p-1\",\"quantity\":1}");
        assertThat(registry.validatePayload("OrderCreated", 4, payload))
                .isNotEmpty();
    }

    @Test
    void invalidPayload_missingRequiredField_isReported() throws Exception {
        JsonNode payload = MAPPER.readTree(
                "{\"orderId\":\"" + UUID.randomUUID() + "\",\"customerId\":\"c-1\"}");
        assertThat(registry.validatePayload("OrderCreated", 4, payload)).isNotEmpty();
    }

    @Test
    void invalidPayload_enumValueOutsideVocabulary_isReported() throws Exception {
        // failureCode вне словаря enum (свободный текст) — нарушение схемы:
        // consumer отправит запись в DLT (SCHEMA_VIOLATION) без retry.
        JsonNode payload = MAPPER.readTree(
                "{\"orderId\":\"" + UUID.randomUUID() + "\",\"reason\":\"x\","
                        + "\"failureCode\":\"SOME_FREE_TEXT\"}");
        assertThat(registry.validatePayload("InventoryFailed", 3, payload)).isNotEmpty();
        // a) то же самое — по схеме v2 (BACKORDER там ещё не существует)
        assertThat(registry.validatePayload("InventoryFailed", 2, payload)).isNotEmpty();
    }

    @Test
    void unknownVersion_hasNoSchema_validationSkipped() throws Exception {
        JsonNode payload = MAPPER.readTree("{\"anything\":1}");
        assertThat(registry.hasSchema("OrderCreated", 99)).isFalse();
        assertThat(registry.validatePayload("OrderCreated", 99, payload)).isEmpty();
    }

    @Test
    void registerDuplicateSchema_isRejected() throws Exception {
        JsonNode v4 = registry.schemaFor("OrderCreated", 4).orElseThrow();
        assertThatThrownBy(() -> registry.registerSchema("OrderCreated", 4, v4))
                .isInstanceOf(IllegalStateException.class);
    }
}
