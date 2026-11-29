package com.example.mq.order.events;

import com.example.mq.common.PaymentCompletedEvent;
import com.example.mq.order.service.OrderService;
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
 * Проверка wiring consumer'а: manual ack отправляется только после
 * успешной обработки; при ошибке — не отправляется (сообщение будет
 * передоставлено брокером).
 */
@ExtendWith(MockitoExtension.class)
class PaymentCompletedListenerTest {

    @Mock
    private OrderService orderService;

    @Mock
    private Channel channel;

    private PaymentCompletedListener listener;

    @BeforeEach
    void setUp() {
        listener = new PaymentCompletedListener(orderService);
    }

    @Test
    void onPaymentCompleted_shouldProcessAndAck() throws IOException {
        PaymentCompletedEvent event = PaymentCompletedEvent.forPayment(
                java.util.UUID.randomUUID(), java.util.UUID.randomUUID(),
                new java.math.BigDecimal("10.00"), "corr-1");

        listener.onPaymentCompleted(event, channel, 42L);

        verify(orderService).handlePaymentCompleted(event);
        verify(channel).basicAck(42L, false);
    }

    @Test
    void onPaymentCompleted_whenProcessingFails_shouldNotAck() throws IOException {
        PaymentCompletedEvent event = PaymentCompletedEvent.forPayment(
                java.util.UUID.randomUUID(), java.util.UUID.randomUUID(),
                new java.math.BigDecimal("10.00"), "corr-1");
        doThrow(new IllegalStateException("db down"))
                .when(orderService).handlePaymentCompleted(event);

        assertThatThrownBy(() -> listener.onPaymentCompleted(event, channel, 42L))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("db down");

        verify(channel, never()).basicAck(anyLong(), anyBoolean());
    }
}