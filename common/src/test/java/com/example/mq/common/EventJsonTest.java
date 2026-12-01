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
 * Тест контракта JSON-сериализации событий.
 *
 * Маппер собран так же, как «стандартный» ObjectMapper Spring Boot
 * (JavaTimeModule + даты в ISO-8601, а не в timestamp), поэтому тест
 * фиксирует реальный формат сообщений в RabbitMQ.
 */
class EventJsonTest {

    private final ObjectMapper mapper = new ObjectMapper()
            .registerModule(new JavaTimeModule())
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);

    @Test
    void orderCreatedEvent_serializesToExpectedJson() throws Exception {
        OrderCreatedEvent event = OrderCreatedEvent.forOrder(
                UUID.randomUUID(), "customer-1", new BigDecimal("123.45"), "corr-42");

        JsonNode node = mapper.valueToTree(event);

        // все поля контракта присутствуют и названы ожидаемо
        assertThat(node.fieldNames()).toIterable()
                .containsExactlyInAnyOrder("eventId", "orderId", "customerId", "amount",
                        "occurredAt", "correlationId");
        assertThat(node.get("eventId").asText()).isEqualTo(event.eventId().toString());
        assertThat(node.get("orderId").asText()).isEqualTo(event.orderId().toString());
        assertThat(node.get("customerId").asText()).isEqualTo("customer-1");
        // сумма — JSON-число, а не строка
        assertThat(node.get("amount").isNumber()).isTrue();
        assertThat(new BigDecimal(node.get("amount").asText())).isEqualByComparingTo("123.45");
        // время — строка ISO-8601, а не числовой timestamp
        assertThat(node.get("occurredAt").isTextual()).isTrue();
        assertThat(Instant.parse(node.get("occurredAt").asText())).isEqualTo(event.occurredAt());
        assertThat(node.get("correlationId").asText()).isEqualTo("corr-42");

        // и обратно: JSON -> объект (сумму сравниваем по значению:
        // у BigDecimal.equals() различаются 99.90 и 99.9, а JSON нормализует scale)
        OrderCreatedEvent back = mapper.readValue(node.toString(), OrderCreatedEvent.class);
        assertOrderCreatedEquals(event, back);
    }

    private void assertOrderCreatedEquals(OrderCreatedEvent expected, OrderCreatedEvent actual) {
        assertThat(actual.eventId()).isEqualTo(expected.eventId());
        assertThat(actual.orderId()).isEqualTo(expected.orderId());
        assertThat(actual.customerId()).isEqualTo(expected.customerId());
        assertThat(actual.amount()).isEqualByComparingTo(expected.amount());
        assertThat(actual.occurredAt()).isEqualTo(expected.occurredAt());
        assertThat(actual.correlationId()).isEqualTo(expected.correlationId());
    }

    private void assertPaymentCompletedEquals(PaymentCompletedEvent expected, PaymentCompletedEvent actual) {
        assertThat(actual.eventId()).isEqualTo(expected.eventId());
        assertThat(actual.paymentId()).isEqualTo(expected.paymentId());
        assertThat(actual.orderId()).isEqualTo(expected.orderId());
        assertThat(actual.amount()).isEqualByComparingTo(expected.amount());
        assertThat(actual.occurredAt()).isEqualTo(expected.occurredAt());
        assertThat(actual.correlationId()).isEqualTo(expected.correlationId());
    }

    @Test
    void paymentCompletedEvent_serializesToExpectedJson() throws Exception {
        UUID paymentId = UUID.randomUUID();
        UUID orderId = UUID.randomUUID();
        PaymentCompletedEvent event = PaymentCompletedEvent.forPayment(
                paymentId, orderId, new BigDecimal("99.90"), "corr-7");

        JsonNode node = mapper.valueToTree(event);

        assertThat(node.fieldNames()).toIterable()
                .containsExactlyInAnyOrder("eventId", "paymentId", "orderId", "amount",
                        "occurredAt", "correlationId");
        assertThat(node.get("paymentId").asText()).isEqualTo(paymentId.toString());
        assertThat(node.get("orderId").asText()).isEqualTo(orderId.toString());
        assertThat(node.get("amount").isNumber()).isTrue();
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
                "eventId", "orderId", "amount", "occurredAt", "correlationId");
        assertThat(paidNode.path("orderId").asText()).isEqualTo(orderId.toString());
        assertThat(paidNode.path("amount").isNumber()).isTrue();
        assertThat(Instant.parse(paidNode.path("occurredAt").asText())).isEqualTo(paid.occurredAt());
        OrderPaidEvent paidBack = mapper.readValue(paidNode.toString(), OrderPaidEvent.class);
        assertThat(paidBack).isEqualTo(paid);

        OrderCancelledEvent cancelled = OrderCancelledEvent.forOrder(orderId, "corr-9");
        JsonNode cancelledNode = mapper.valueToTree(cancelled);
        assertThat(cancelledNode.fieldNames()).toIterable().containsExactlyInAnyOrder(
                "eventId", "orderId", "occurredAt", "correlationId");
        OrderCancelledEvent cancelledBack = mapper.readValue(
                cancelledNode.toString(), OrderCancelledEvent.class);
        assertThat(cancelledBack).isEqualTo(cancelled);
    }

    @Test
    void inventoryEvents_serializeToExpectedJson() throws Exception {
        UUID orderId = UUID.randomUUID();

        InventoryReservedEvent reserved = InventoryReservedEvent.forOrder(orderId, "corr-3");
        JsonNode reservedNode = mapper.valueToTree(reserved);
        assertThat(reservedNode.fieldNames()).toIterable().containsExactlyInAnyOrder(
                "eventId", "orderId", "occurredAt", "correlationId");
        InventoryReservedEvent reservedBack = mapper.readValue(
                reservedNode.toString(), InventoryReservedEvent.class);
        assertThat(reservedBack).isEqualTo(reserved);

        InventoryFailedEvent failed =
                InventoryFailedEvent.forOrder(orderId, "out of stock", "corr-3");
        JsonNode failedNode = mapper.valueToTree(failed);
        assertThat(failedNode.fieldNames()).toIterable().containsExactlyInAnyOrder(
                "eventId", "orderId", "reason", "occurredAt", "correlationId");
        assertThat(failedNode.path("reason").asText()).isEqualTo("out of stock");
        InventoryFailedEvent failedBack = mapper.readValue(
                failedNode.toString(), InventoryFailedEvent.class);
        assertThat(failedBack).isEqualTo(failed);
    }
}
