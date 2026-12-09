package com.example.mq.common;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

/**
 * Тест контракта JSON-сериализации событий (схемы payload'а).
 *
 * Маппер собран так же, как «стандартный» ObjectMapper Spring Boot
 * (JavaTimeModule + даты в ISO-8601, а не в timestamp), поэтому тест
 * фиксирует реальный формат сообщений в RabbitMQ/Kafka.
 *
 * <p>Этап 8D: в схемах всех событий появилось поле {@code eventVersion}
 * (версия схемы payload'а), у OrderCreated — v3 с опциональным
 * {@code channel}. Само событие в топике обёрнуто в конверт
 * {@link EventEnvelope} (eventId/eventType/eventVersion/occurredAt/
 * correlationId/payload) — сериализация конверта покрыта
 * {@code EventEnvelopeCodecTest}.
 */
class EventJsonTest {

    private final ObjectMapper mapper = new ObjectMapper()
            .registerModule(new JavaTimeModule())
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);

    @Test
    void orderCreatedEvent_v4_serializesToExpectedJson() throws Exception {
        OrderCreatedEvent event = OrderCreatedEvent.forOrder(
                UUID.randomUUID(), "customer-1", new BigDecimal("123.45"),
                "product-1", 2, "web", "corr-42");

        JsonNode node = mapper.valueToTree(event);

        // все поля контракта присутствуют и названы ожидаемо
        // (productId/quantity — этап 8; channel — этап 8D; discountCode — этап 12)
        assertThat(node.fieldNames()).toIterable()
                .containsExactlyInAnyOrder("eventId", "eventVersion", "orderId",
                        "customerId", "amount", "productId", "quantity", "channel",
                        "discountCode", "occurredAt", "correlationId");
        assertThat(node.get("eventId").asText()).isEqualTo(event.eventId().toString());
        // этап 12: версия схемы payload'а
        assertThat(node.get("eventVersion").asInt()).isEqualTo(4);
        assertThat(node.get("orderId").asText()).isEqualTo(event.orderId().toString());
        assertThat(node.get("customerId").asText()).isEqualTo("customer-1");
        // сумма — JSON-число, а не строка
        assertThat(node.get("amount").isNumber()).isTrue();
        assertThat(new BigDecimal(node.get("amount").asText())).isEqualByComparingTo("123.45");
        // этап 8: товар и количество; этап 8D: канал (опциональное поле)
        assertThat(node.get("productId").asText()).isEqualTo("product-1");
        assertThat(node.get("quantity").asInt()).isEqualTo(2);
        assertThat(node.get("channel").asText()).isEqualTo("web");
        // время — строка ISO-8601, а не числовой timestamp
        assertThat(node.get("occurredAt").isTextual()).isTrue();
        assertThat(Instant.parse(node.get("occurredAt").asText())).isEqualTo(event.occurredAt());
        assertThat(node.get("correlationId").asText()).isEqualTo("corr-42");

        // и обратно: JSON -> объект (сумму сравниваем по значению:
        // у BigDecimal.equals() различаются 99.90 и 99.9, а JSON нормализует scale)
        OrderCreatedEvent back = mapper.readValue(node.toString(), OrderCreatedEvent.class);
        assertOrderCreatedEquals(event, back);
    }

    @Test
    void orderCreatedEvent_v1_withoutOptionalFields_isStillReadable() throws Exception {
        // старая схема (v1: без productId/quantity/channel) — consumer
        // принимает диапазон [1, current] и читает её без ошибок
        OrderCreatedEvent event = OrderCreatedEvent.forOrder(
                UUID.randomUUID(), "customer-old", new BigDecimal("10.00"), "corr-old");

        JsonNode node = mapper.valueToTree(event);
        assertThat(node.get("eventVersion").asInt()).isEqualTo(1);
        assertThat(node.get("productId").isNull()).isTrue();
        assertThat(node.get("quantity").isNull()).isTrue();
        assertThat(node.get("channel").isNull()).isTrue();

        OrderCreatedEvent back = mapper.readValue(node.toString(), OrderCreatedEvent.class);
        assertOrderCreatedEquals(event, back);
    }

    private void assertOrderCreatedEquals(OrderCreatedEvent expected, OrderCreatedEvent actual) {
        assertThat(actual.eventId()).isEqualTo(expected.eventId());
        assertThat(actual.eventVersion()).isEqualTo(expected.eventVersion());
        assertThat(actual.orderId()).isEqualTo(expected.orderId());
        assertThat(actual.customerId()).isEqualTo(expected.customerId());
        assertThat(actual.amount()).isEqualByComparingTo(expected.amount());
        assertThat(actual.productId()).isEqualTo(expected.productId());
        assertThat(actual.quantity()).isEqualTo(expected.quantity());
        assertThat(actual.channel()).isEqualTo(expected.channel());
        assertThat(actual.occurredAt()).isEqualTo(expected.occurredAt());
        assertThat(actual.correlationId()).isEqualTo(expected.correlationId());
    }

    private void assertPaymentCompletedEquals(PaymentCompletedEvent expected, PaymentCompletedEvent actual) {
        assertThat(actual.eventId()).isEqualTo(expected.eventId());
        assertThat(actual.eventVersion()).isEqualTo(expected.eventVersion());
        assertThat(actual.paymentId()).isEqualTo(expected.paymentId());
        assertThat(actual.orderId()).isEqualTo(expected.orderId());
        assertThat(actual.amount()).isEqualByComparingTo(expected.amount());
        assertThat(actual.productId()).isEqualTo(expected.productId());
        assertThat(actual.quantity()).isEqualTo(expected.quantity());
        assertThat(actual.occurredAt()).isEqualTo(expected.occurredAt());
        assertThat(actual.correlationId()).isEqualTo(expected.correlationId());
    }

    @Test
    void paymentCompletedEvent_serializesToExpectedJson() throws Exception {
        UUID paymentId = UUID.randomUUID();
        UUID orderId = UUID.randomUUID();
        PaymentCompletedEvent event = PaymentCompletedEvent.forPayment(
                paymentId, orderId, new BigDecimal("99.90"), "product-7", 1, "corr-7");

        JsonNode node = mapper.valueToTree(event);

        assertThat(node.fieldNames()).toIterable()
                .containsExactlyInAnyOrder("eventId", "eventVersion", "paymentId", "orderId",
                        "amount", "productId", "quantity", "occurredAt", "correlationId");
        assertThat(node.get("eventVersion").asInt()).isEqualTo(2);
        assertThat(node.get("paymentId").asText()).isEqualTo(paymentId.toString());
        assertThat(node.get("orderId").asText()).isEqualTo(orderId.toString());
        assertThat(node.get("amount").isNumber()).isTrue();
        assertThat(node.get("productId").asText()).isEqualTo("product-7");
        assertThat(node.get("quantity").asInt()).isEqualTo(1);
        assertThat(Instant.parse(node.get("occurredAt").asText())).isEqualTo(event.occurredAt());
        assertThat(node.get("correlationId").asText()).isEqualTo("corr-7");

        PaymentCompletedEvent back = mapper.readValue(node.toString(), PaymentCompletedEvent.class);
        assertPaymentCompletedEquals(event, back);
    }

    @Test
    void events_roundTripThroughJsonString() throws Exception {
        OrderCreatedEvent orderCreated = OrderCreatedEvent.forOrder(
                UUID.randomUUID(), "customer-2", new BigDecimal("1.00"), "c1");
        PaymentCompletedEvent paymentCompleted = PaymentCompletedEvent.forPayment(
                UUID.randomUUID(), orderCreated.orderId(), new BigDecimal("1.00"), "c1");

        assertThatCode(() -> {
            OrderCreatedEvent o = mapper.readValue(
                    mapper.writeValueAsString(orderCreated), OrderCreatedEvent.class);
            PaymentCompletedEvent p = mapper.readValue(
                    mapper.writeValueAsString(paymentCompleted), PaymentCompletedEvent.class);
            assertOrderCreatedEquals(orderCreated, o);
            assertPaymentCompletedEquals(paymentCompleted, p);
        }).doesNotThrowAnyException();
    }

    // ---------- события этапа 4 ----------

    @Test
    void orderPaidAndOrderCancelled_serializeToExpectedJson() throws Exception {
        UUID orderId = UUID.randomUUID();

        OrderPaidEvent paid = OrderPaidEvent.forOrder(orderId, new BigDecimal("77.77"), "corr-9");
        JsonNode paidNode = mapper.valueToTree(paid);
        assertThat(paidNode.fieldNames()).toIterable().containsExactlyInAnyOrder(
                "eventId", "eventVersion", "orderId", "amount", "occurredAt", "correlationId");
        assertThat(paidNode.path("eventVersion").asInt()).isEqualTo(1);
        assertThat(paidNode.path("orderId").asText()).isEqualTo(orderId.toString());
        assertThat(paidNode.path("amount").isNumber()).isTrue();
        assertThat(Instant.parse(paidNode.path("occurredAt").asText())).isEqualTo(paid.occurredAt());
        OrderPaidEvent paidBack = mapper.readValue(paidNode.toString(), OrderPaidEvent.class);
        assertThat(paidBack).isEqualTo(paid);

        OrderCancelledEvent cancelled = OrderCancelledEvent.forOrder(orderId, "corr-9");
        JsonNode cancelledNode = mapper.valueToTree(cancelled);
        assertThat(cancelledNode.fieldNames()).toIterable().containsExactlyInAnyOrder(
                "eventId", "eventVersion", "orderId", "occurredAt", "correlationId");
        OrderCancelledEvent cancelledBack = mapper.readValue(
                cancelledNode.toString(), OrderCancelledEvent.class);
        assertThat(cancelledBack).isEqualTo(cancelled);
    }

    @Test
    void inventoryEvents_serializeToExpectedJson() throws Exception {
        UUID orderId = UUID.randomUUID();

        // этап 8: канонический конструктор — с товаром и количеством
        InventoryReservedEvent reserved =
                InventoryReservedEvent.forOrder(orderId, "product-1", 3, "corr-3");
        JsonNode reservedNode = mapper.valueToTree(reserved);
        assertThat(reservedNode.fieldNames()).toIterable().containsExactlyInAnyOrder(
                "eventId", "eventVersion", "orderId", "productId", "quantity",
                "occurredAt", "correlationId");
        assertThat(reservedNode.path("eventVersion").asInt()).isEqualTo(2);
        assertThat(reservedNode.path("productId").asText()).isEqualTo("product-1");
        assertThat(reservedNode.path("quantity").asInt()).isEqualTo(3);
        InventoryReservedEvent reservedBack = mapper.readValue(
                reservedNode.toString(), InventoryReservedEvent.class);
        assertThat(reservedBack).isEqualTo(reserved);

        InventoryFailedEvent failed =
                InventoryFailedEvent.forOrder(orderId, "out of stock", "corr-3");
        JsonNode failedNode = mapper.valueToTree(failed);
        // v1 (legacy): failureCode отсутствует в payload'е (null — поле не сериализуется значением)
        assertThat(failedNode.fieldNames()).toIterable().containsExactlyInAnyOrder(
                "eventId", "eventVersion", "orderId", "reason", "failureCode",
                "occurredAt", "correlationId");
        assertThat(failedNode.path("reason").asText()).isEqualTo("out of stock");
        assertThat(failedNode.path("failureCode").isNull()).isTrue();
        assertThat(failedNode.path("eventVersion").asInt()).isEqualTo(1);
        InventoryFailedEvent failedBack = mapper.readValue(
                failedNode.toString(), InventoryFailedEvent.class);
        assertThat(failedBack).isEqualTo(failed);
    }

    // ---------- события этапа 8 (saga: компенсация) ----------

    @Test
    void paymentRefundedEvent_serializesToExpectedJson() throws Exception {
        UUID paymentId = UUID.randomUUID();
        UUID orderId = UUID.randomUUID();

        PaymentRefundedEvent event =
                PaymentRefundedEvent.forRefund(paymentId, orderId, new BigDecimal("55.50"), "corr-8");
        JsonNode node = mapper.valueToTree(event);
        assertThat(node.fieldNames()).toIterable().containsExactlyInAnyOrder(
                "eventId", "eventVersion", "paymentId", "orderId", "amount",
                "occurredAt", "correlationId");
        assertThat(node.path("eventVersion").asInt()).isEqualTo(1);
        assertThat(node.path("paymentId").asText()).isEqualTo(paymentId.toString());
        assertThat(node.path("orderId").asText()).isEqualTo(orderId.toString());
        assertThat(node.path("amount").isNumber()).isTrue();

        PaymentRefundedEvent back = mapper.readValue(node.toString(), PaymentRefundedEvent.class);
        // поле-в-поле: round-trip у BigDecimal нормализует scale (55.50 -> 55.5),
        // а BigDecimal.equals() на scale реагирует — см. комментарий выше в файле
        assertThat(back.eventId()).isEqualTo(event.eventId());
        assertThat(back.eventVersion()).isEqualTo(event.eventVersion());
        assertThat(back.paymentId()).isEqualTo(event.paymentId());
        assertThat(back.orderId()).isEqualTo(event.orderId());
        assertThat(back.amount()).isEqualByComparingTo(event.amount());
        assertThat(back.occurredAt()).isEqualTo(event.occurredAt());
        assertThat(back.correlationId()).isEqualTo(event.correlationId());
    }

    @Test
    void orderFailedEvent_serializesToExpectedJson() throws Exception {
        UUID orderId = UUID.randomUUID();

        OrderFailedEvent event =
                OrderFailedEvent.forOrder(orderId, "inventory failed: out of stock", "corr-8");
        JsonNode node = mapper.valueToTree(event);
        assertThat(node.fieldNames()).toIterable().containsExactlyInAnyOrder(
                "eventId", "eventVersion", "orderId", "reason", "occurredAt", "correlationId");
        assertThat(node.path("reason").asText()).isEqualTo("inventory failed: out of stock");

        OrderFailedEvent back = mapper.readValue(node.toString(), OrderFailedEvent.class);
        assertThat(back).isEqualTo(event);
    }

    // ---------- событие этапа 8D (новый eventType) ----------

    @Test
    void orderConfirmedEvent_serializesToExpectedJson() throws Exception {
        UUID orderId = UUID.randomUUID();

        OrderConfirmedEvent event = OrderConfirmedEvent.forOrder(orderId, "corr-8d");
        JsonNode node = mapper.valueToTree(event);
        assertThat(node.fieldNames()).toIterable().containsExactlyInAnyOrder(
                "eventId", "eventVersion", "orderId", "occurredAt", "correlationId");
        assertThat(node.path("eventVersion").asInt()).isEqualTo(1);
        assertThat(node.path("orderId").asText()).isEqualTo(orderId.toString());

        OrderConfirmedEvent back = mapper.readValue(node.toString(), OrderConfirmedEvent.class);
        assertThat(back).isEqualTo(event);
    }
}
