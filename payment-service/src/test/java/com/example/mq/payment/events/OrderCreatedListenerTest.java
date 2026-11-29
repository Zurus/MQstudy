package com.example.mq.payment.events;

import com.example.mq.common.OrderCreatedEvent;
import com.example.mq.payment.service.PaymentService;
import com.rabbitmq.client.Channel;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.io.IOException;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Проверка wiring consumer'а payment-service: manual ack — только
 * после успешной обработки OrderCreated.
 */
@ExtendWith(MockitoExtension.class)
class OrderCreatedListenerTest {

    @Mock
    private PaymentService paymentService;

    @Mock
    private Channel channel;

    private OrderCreatedListener listener;

    @BeforeEach
    void setUp() {
        listener = new OrderCreatedListener(paymentService);
    }

    @Test
    void onOrderCreated_shouldProcessAndAck() throws IOException {
        OrderCreatedEvent event = OrderCreatedEvent.forOrder(
                java.util.UUID.randomUUID(), "customer-1",
                new java.math.BigDecimal("10.00"), "corr-1");

        listener.onOrderCreated(event, channel, 7L);

        verify(paymentService).handleOrderCreated(event);
        verify(channel).basicAck(7L, false);
    }

    @Test
    void onOrderCreated_whenProcessingFails_shouldNotAck() throws IOException {
        OrderCreatedEvent event = OrderCreatedEvent.forOrder(
                java.util.UUID.randomUUID(), "customer-1",
                new java.math.BigDecimal("10.00"), "corr-1");
        doThrow(new IllegalStateException("db down"))
                .when(paymentService).handleOrderCreated(event);

        assertThatThrownBy(() -> listener.onOrderCreated(event, channel, 7L))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("db down");

        verify(channel, never()).basicAck(anyLong(), anyBoolean());
    }
}
