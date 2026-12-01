package com.example.mq.audit.events;

import com.example.mq.audit.domain.AuditEntry;
import com.example.mq.audit.persistence.AuditEntryRepository;
import com.example.mq.common.InventoryReservedEvent;
import com.example.mq.common.OrderCancelledEvent;
import com.example.mq.common.OrderCreatedEvent;
import com.example.mq.common.OrderPaidEvent;
import com.example.mq.common.PaymentCompletedEvent;
import com.example.mq.common.RabbitConstants;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageBuilder;
import org.springframework.amqp.core.MessageProperties;

import java.math.BigDecimal;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Unit-тесты AuditListener (этап 4): fanout-получатель «знает» все типы
 * событий — новые типы не требуют изменения кода аудита.
 */
@ExtendWith(MockitoExtension.class)
class AuditListenerTest {

    private final ObjectMapper objectMapper = new ObjectMapper()
            .registerModule(new JavaTimeModule())
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);

    @Mock
    private AuditEntryRepository repository;

    private AuditListener listener;

    @BeforeEach
    void setUp() {
        listener = new AuditListener(objectMapper, repository);
        when(repository.save(any(AuditEntry.class))).thenAnswer(inv -> inv.getArgument(0));
    }

    private Message messageAs(Object event) {
        try {
            MessageProperties properties = new MessageProperties();
            properties.setHeader(RabbitConstants.TYPE_ID_HEADER, event.getClass().getName());
            return MessageBuilder.withBody(objectMapper.writeValueAsBytes(event))
                    .andProperties(properties)
                    .build();
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    @Test
    void onMessage_orderCreated_shouldStoreWithTypeAndCorrelationId() throws Exception {
        UUID orderId = UUID.randomUUID();
        OrderCreatedEvent event = OrderCreatedEvent.forOrder(orderId, "c1",
                new BigDecimal("5.00"), "corr-a1");

        listener.onMessage(messageAs(event));

        ArgumentCaptor<AuditEntry> captor = ArgumentCaptor.forClass(AuditEntry.class);
        verify(repository).save(captor.capture());
        AuditEntry stored = captor.getValue();
        assertThat(stored.getId()).isEqualTo(event.eventId());
        assertThat(stored.getType()).isEqualTo(OrderCreatedEvent.class.getName());
        assertThat(stored.getCorrelationId()).isEqualTo("corr-a1");
        assertThat(stored.getOccurredAt()).isEqualTo(event.occurredAt());
        assertThat(stored.getPayload()).contains(orderId.toString());
    }

    @Test
    void onMessage_allStage4EventTypes_shouldAllBeStored() throws Exception {
        UUID orderId = UUID.randomUUID();
        listener.onMessage(messageAs(OrderCreatedEvent.forOrder(orderId, "c",
                new BigDecimal("1.00"), "corr-a2")));
        listener.onMessage(messageAs(OrderPaidEvent.forOrder(orderId,
                new BigDecimal("1.00"), "corr-a2")));
        listener.onMessage(messageAs(OrderCancelledEvent.forOrder(orderId, "corr-a3")));
        listener.onMessage(messageAs(PaymentCompletedEvent.forPayment(
                UUID.randomUUID(), orderId, new BigDecimal("1.00"), "corr-a2")));
        listener.onMessage(messageAs(InventoryReservedEvent.forOrder(orderId, "corr-a2")));

        ArgumentCaptor<AuditEntry> captor = ArgumentCaptor.forClass(AuditEntry.class);
        verify(repository, times(5)).save(captor.capture());
        assertThat(captor.getAllValues())
                .extracting(AuditEntry::getType)
                .containsExactly(
                        OrderCreatedEvent.class.getName(),
                        OrderPaidEvent.class.getName(),
                        OrderCancelledEvent.class.getName(),
                        PaymentCompletedEvent.class.getName(),
                        InventoryReservedEvent.class.getName());
    }

    @Test
    void onMessage_unknownBody_shouldStillBeStoredWithUnknownType() throws Exception {
        MessageProperties properties = new MessageProperties();
        Message poison = MessageBuilder.withBody("garbage".getBytes())
                .andProperties(properties)
                .build();

        listener.onMessage(poison);

        ArgumentCaptor<AuditEntry> captor = ArgumentCaptor.forClass(AuditEntry.class);
        verify(repository).save(captor.capture());
        assertThat(captor.getValue().getType()).isEqualTo("unknown");
        assertThat(captor.getValue().getPayload()).isEqualTo("garbage");
    }
}
