package com.example.mq.order.outbox;

import com.example.mq.common.OrderCancelledEvent;
import com.example.mq.common.OrderCreatedEvent;
import com.example.mq.common.OrderPaidEvent;
import com.example.mq.order.persistence.OutboxEntryRepository;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.math.BigDecimal;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.verify;

/**
 * Unit-тесты OutboxOrderEventPublisher (этап 7): «публикатор» событий
 * заказа в Kafka-режиме — это запись в outbox, а НЕ вызов брокера.
 *
 * <p>Ключевое утверждение: publish* создаёт outbox-запись (PENDING) с
 * корректным payload (JSON события, eventId внутри) и НЕ ходит в Kafka —
 * в брокере «ходит» только relay.
 */
@ExtendWith(MockitoExtension.class)
class OutboxOrderEventPublisherTest {

    @Mock
    private OutboxEntryRepository outbox;

    private ObjectMapper objectMapper;
    private OutboxOrderEventPublisher publisher;

    private final UUID orderId = UUID.randomUUID();
    private final BigDecimal amount = new BigDecimal("150.00");

    @BeforeEach
    void setUp() {
        // тот же ObjectMapper, что и в приложении (Boot: JavaTimeModule,
        // даты — строки ISO-8601)
        objectMapper = new ObjectMapper()
                .registerModule(new JavaTimeModule())
                .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
        publisher = new OutboxOrderEventPublisher(outbox, objectMapper);
    }

    @Test
    void publishOrderCreated_writesOutboxEntry_pending() {
        publisher.publishOrderCreated(
                OrderCreatedEvent.forOrder(orderId, "customer-1", amount, "corr-1"));

        OutboxEntry entry = capturedEntry();
        assertThat(entry.getAggregateType()).isEqualTo("Order");
        assertThat(entry.getAggregateId()).isEqualTo(orderId);
        assertThat(entry.getEventType()).isEqualTo(OutboxEventType.ORDER_CREATED);
        assertThat(entry.getStatus()).isEqualTo(OutboxStatus.PENDING);
        assertThat(entry.getCreatedAt()).isNotNull();
        assertThat(entry.getProcessedAt()).isNull();
        assertThat(entry.getRetryCount()).isZero();
        assertThat(entry.getNextRetryAt()).isNull();

        JsonNode payload = readPayload(entry);
        assertThat(payload.get("orderId").asText()).isEqualTo(orderId.toString());
        assertThat(payload.get("customerId").asText()).isEqualTo("customer-1");
        assertThat(payload.get("amount").decimalValue()).isEqualByComparingTo(amount);
        assertThat(payload.get("correlationId").asText()).isEqualTo("corr-1");
        // idempotency key для consumer'а (этап 6) — в payload
        assertThat(payload.get("eventId").asText()).isNotBlank();
    }

    @Test
    void publishOrderPaid_writesOutboxEntry() {
        publisher.publishOrderPaid(OrderPaidEvent.forOrder(orderId, amount, "corr-1"));

        OutboxEntry entry = capturedEntry();
        assertThat(entry.getEventType()).isEqualTo(OutboxEventType.ORDER_PAID);
        assertThat(entry.getStatus()).isEqualTo(OutboxStatus.PENDING);

        JsonNode payload = readPayload(entry);
        assertThat(payload.get("orderId").asText()).isEqualTo(orderId.toString());
        assertThat(payload.get("eventId").asText()).isNotBlank();
    }

    @Test
    void publishOrderCancelled_writesOutboxEntry() {
        publisher.publishOrderCancelled(OrderCancelledEvent.forOrder(orderId, "corr-1"));

        OutboxEntry entry = capturedEntry();
        assertThat(entry.getEventType()).isEqualTo(OutboxEventType.ORDER_CANCELLED);
        assertThat(entry.getStatus()).isEqualTo(OutboxStatus.PENDING);

        JsonNode payload = readPayload(entry);
        assertThat(payload.get("orderId").asText()).isEqualTo(orderId.toString());
        assertThat(payload.get("eventId").asText()).isNotBlank();
    }

    private OutboxEntry capturedEntry() {
        ArgumentCaptor<OutboxEntry> captor = ArgumentCaptor.forClass(OutboxEntry.class);
        verify(outbox).save(captor.capture());
        return captor.getValue();
    }

    private JsonNode readPayload(OutboxEntry entry) {
        try {
            return objectMapper.readTree(entry.getPayload());
        } catch (Exception e) {
            throw new IllegalStateException("outbox payload должен быть JSON", e);
        }
    }
}
