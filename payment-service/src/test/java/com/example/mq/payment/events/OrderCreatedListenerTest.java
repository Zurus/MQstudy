package com.example.mq.payment.events;

import com.example.mq.common.MqProperties;
import com.example.mq.common.OrderCreatedEvent;
import com.example.mq.common.RabbitConstants;
import com.example.mq.common.errors.EventPublishException;
import com.example.mq.common.errors.NonRetryableException;
import com.example.mq.common.errors.TransientException;
import com.example.mq.common.publishing.ConfirmingPublisher;
import com.example.mq.payment.service.PaymentService;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.rabbitmq.client.Channel;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageBuilder;
import org.springframework.dao.CannotAcquireLockException;

import java.math.BigDecimal;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

/**
 * Unit-тесты таблицы ошибок consumer'а (этап 3): OrderCreatedListener.
 *
 *  - успех                    -> basicAck;
 *  - TransientException, есть попытки -> копия в retry-очередь (x-retry-count++,
 *                                        TTL = backoff), оригинал basicAck;
 *  - TransientException, retry исчерпаны -> basicNack(requeue=false) -> DLQ;
 *  - NonRetryableException    -> сразу DLQ;
 *  - unexpected Exception     -> сразу DLQ;
 *  - EventPublishException (PaymentCompleted не подтверждён брокером)
 *                             -> как transient (retry);
 *  - DataAccessException (БД временно недоступна)
 *                             -> как transient (retry);
 *  - poison (битый JSON)      -> сразу DLQ.
 */
@ExtendWith(MockitoExtension.class)
class OrderCreatedListenerTest {

    @Mock
    private PaymentService paymentService;

    @Mock
    private ConfirmingPublisher confirmingPublisher;

    @Mock
    private Channel channel;

    private ObjectMapper objectMapper;
    private OrderCreatedListener listener;

    private static final long DELIVERY_TAG = 42L;

    @BeforeEach
    void setUp() {
        objectMapper = new ObjectMapper().registerModule(new JavaTimeModule());
        listener = new OrderCreatedListener(
                paymentService, confirmingPublisher, objectMapper, new MqProperties());
    }

    private Message message(OrderCreatedEvent event, int retryCount) throws Exception {
        Message message = MessageBuilder.withBody(objectMapper.writeValueAsBytes(event))
                .setContentType("application/json")
                .build();
        if (retryCount > 0) {
            message.getMessageProperties()
                    .setHeader(RabbitConstants.RETRY_COUNT_HEADER, retryCount);
        }
        message.getMessageProperties().setDeliveryTag(DELIVERY_TAG);
        return message;
    }

    private OrderCreatedEvent event() {
        return OrderCreatedEvent.forOrder(
                UUID.randomUUID(), "customer-1", new BigDecimal("100.00"), "corr-1");
    }

    @Test
    void onOrderCreated_success_shouldAck() throws Exception {
        OrderCreatedEvent event = event();

        listener.onOrderCreated(message(event, 0), channel);

        verify(paymentService).handleOrderCreated(event);
        verify(channel).basicAck(DELIVERY_TAG, false);
        verify(channel, never()).basicNack(anyLong(), anyBoolean(), anyBoolean());
        verify(confirmingPublisher, never()).publish(anyString(), anyString(), any(Message.class), anyString());
    }

    @Test
    void onOrderCreated_transientWithRetriesLeft_shouldPublishRetryCopyAndAck() throws Exception {
        OrderCreatedEvent event = event();
        doThrow(new TransientException("payment gateway unavailable"))
                .when(paymentService).handleOrderCreated(event);

        listener.onOrderCreated(message(event, 0), channel);

        ArgumentCaptor<Message> retryMessage = ArgumentCaptor.forClass(Message.class);
        verify(confirmingPublisher).publish(
                eq(RabbitConstants.EXCHANGE),
                eq(RabbitConstants.ORDER_CREATED_RETRY_ROUTING_KEY),
                retryMessage.capture(),
                anyString());

        Object retryCount = retryMessage.getValue().getMessageProperties()
                .getHeader(RabbitConstants.RETRY_COUNT_HEADER);
        assertThat(retryCount).isEqualTo(1);
        assertThat(retryMessage.getValue().getMessageProperties().getExpiration())
                .isEqualTo("1000");
        assertThat(new String(retryMessage.getValue().getBody()))
                .contains(event.orderId().toString());

        verify(channel).basicAck(DELIVERY_TAG, false);
        verify(channel, never()).basicNack(anyLong(), anyBoolean(), anyBoolean());
    }

    @Test
    void onOrderCreated_transientSecondAttempt_shouldGrowDelay() throws Exception {
        OrderCreatedEvent event = event();
        doThrow(new TransientException("payment gateway unavailable"))
                .when(paymentService).handleOrderCreated(event);

        // x-retry-count=1 -> следующая попытка №2, TTL = 2s (backoff(1))
        listener.onOrderCreated(message(event, 1), channel);

        ArgumentCaptor<Message> retryMessage = ArgumentCaptor.forClass(Message.class);
        verify(confirmingPublisher).publish(
                eq(RabbitConstants.EXCHANGE),
                eq(RabbitConstants.ORDER_CREATED_RETRY_ROUTING_KEY),
                retryMessage.capture(),
                anyString());
        Object retryCount = retryMessage.getValue().getMessageProperties()
                .getHeader(RabbitConstants.RETRY_COUNT_HEADER);
        assertThat(retryCount).isEqualTo(2);
        assertThat(retryMessage.getValue().getMessageProperties().getExpiration())
                .isEqualTo("2000");
    }

    @Test
    void onOrderCreated_transientRetriesExhausted_shouldGoToDlq() throws Exception {
        OrderCreatedEvent event = event();
        doThrow(new TransientException("payment gateway unavailable"))
                .when(paymentService).handleOrderCreated(event);

        // max-retries = 3: x-retry-count уже 3 -> в DLQ
        listener.onOrderCreated(message(event, 3), channel);

        verify(channel).basicNack(DELIVERY_TAG, false, false);
        verify(channel, never()).basicAck(anyLong(), anyBoolean());
        verify(confirmingPublisher, never()).publish(anyString(), anyString(), any(Message.class), anyString());
    }

    @Test
    void onOrderCreated_nonRetryable_shouldGoToDlqImmediately() throws Exception {
        OrderCreatedEvent event = event();
        doThrow(new NonRetryableException("payment declined by gateway"))
                .when(paymentService).handleOrderCreated(event);

        listener.onOrderCreated(message(event, 0), channel);

        verify(channel).basicNack(DELIVERY_TAG, false, false);
        verify(channel, never()).basicAck(anyLong(), anyBoolean());
        verify(confirmingPublisher, never()).publish(anyString(), anyString(), any(Message.class), anyString());
    }

    @Test
    void onOrderCreated_unexpectedError_shouldGoToDlq() throws Exception {
        OrderCreatedEvent event = event();
        doThrow(new IllegalStateException("unexpected bug"))
                .when(paymentService).handleOrderCreated(event);

        listener.onOrderCreated(message(event, 0), channel);

        verify(channel).basicNack(DELIVERY_TAG, false, false);
        verify(channel, never()).basicAck(anyLong(), anyBoolean());
    }

    @Test
    void onOrderCreated_eventPublishFailure_shouldBeTreatedAsTransient() throws Exception {
        OrderCreatedEvent event = event();
        // платёж COMPLETED записан, но PaymentCompleted не подтверждён брокером —
        // обработку считать завершённой нельзя: retry (повтор будет идемпотентным)
        doThrow(new EventPublishException("PaymentCompleted not confirmed by broker"))
                .when(paymentService).handleOrderCreated(event);

        listener.onOrderCreated(message(event, 0), channel);

        verify(confirmingPublisher).publish(
                eq(RabbitConstants.EXCHANGE),
                eq(RabbitConstants.ORDER_CREATED_RETRY_ROUTING_KEY),
                any(Message.class),
                anyString());
        verify(channel).basicAck(DELIVERY_TAG, false);
        verify(channel, never()).basicNack(anyLong(), anyBoolean(), anyBoolean());
    }

    @Test
    void onOrderCreated_dataAccessException_shouldBeTreatedAsTransient() throws Exception {
        OrderCreatedEvent event = event();
        // Spring оборачивает ошибки БД (timeout, lock, потеря соединения) в
        // DataAccessException: для consumer'а это transient -> retry
        doThrow(new CannotAcquireLockException("db lock timeout"))
                .when(paymentService).handleOrderCreated(event);

        listener.onOrderCreated(message(event, 0), channel);

        verify(confirmingPublisher).publish(
                eq(RabbitConstants.EXCHANGE),
                eq(RabbitConstants.ORDER_CREATED_RETRY_ROUTING_KEY),
                any(Message.class),
                anyString());
        verify(channel).basicAck(DELIVERY_TAG, false);
        verify(channel, never()).basicNack(anyLong(), anyBoolean(), anyBoolean());
    }

    @Test
    void onOrderCreated_poisonMessage_shouldGoToDlqWithoutServiceCall() throws Exception {
        Message poison = MessageBuilder.withBody("not-json {".getBytes())
                .setContentType("application/json")
                .build();
        poison.getMessageProperties().setDeliveryTag(DELIVERY_TAG);

        listener.onOrderCreated(poison, channel);

        verify(channel).basicNack(DELIVERY_TAG, false, false);
        verify(paymentService, never()).handleOrderCreated(any());
        verify(confirmingPublisher, never()).publish(anyString(), anyString(), any(Message.class), anyString());
    }
}
