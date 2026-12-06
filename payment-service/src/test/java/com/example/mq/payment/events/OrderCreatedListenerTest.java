package com.example.mq.payment.events;

import com.example.mq.common.MqProperties;
import com.example.mq.common.OrderCreatedEvent;
import com.example.mq.common.PaymentCompletedEvent;
import com.example.mq.common.RabbitConstants;
import com.example.mq.common.errors.EventPublishException;
import com.example.mq.common.errors.NonRetryableException;
import com.example.mq.common.errors.TransientException;
import com.example.mq.common.metrics.ConsumerMetrics;
import com.example.mq.common.observation.CorrelationContext;
import com.example.mq.common.publishing.ConfirmingPublisher;
import com.example.mq.payment.domain.Payment;
import com.example.mq.payment.service.PaymentService;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.rabbitmq.client.Channel;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.AfterEach;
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
import static org.mockito.Mockito.when;

/**
 * Unit-тесты таблицы ошибок consumer'а (этап 3, обновлён в этапе 5):
 * OrderCreatedListener (RabbitMQ-режим).
 *
 *  - успех                    -> basicAck (+ публикация PaymentCompleted);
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
    private PaymentEventPublisher paymentEvents;

    @Mock
    private Channel channel;

    private ObjectMapper objectMapper;
    private OrderCreatedListener listener;

    private static final long DELIVERY_TAG = 42L;

    @BeforeEach
    void setUp() {
        objectMapper = new ObjectMapper().registerModule(new JavaTimeModule());
        listener = new OrderCreatedListener(
                paymentService, confirmingPublisher, paymentEvents, objectMapper,
                new MqProperties());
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

    private Payment completedPayment(UUID orderId) {
        Payment payment = Payment.start(orderId, new BigDecimal("100.00"));
        payment.complete();
        return payment;
    }

    @Test
    void onOrderCreated_success_shouldAckAndPublishPaymentCompleted() throws Exception {
        OrderCreatedEvent event = event();
        Payment completed = completedPayment(event.orderId());
        when(paymentService.processOrderCreated(event)).thenReturn(completed);

        listener.onOrderCreated(message(event, 0), channel);

        ArgumentCaptor<PaymentCompletedEvent> eventCaptor =
                ArgumentCaptor.forClass(PaymentCompletedEvent.class);
        verify(paymentEvents).publishPaymentCompleted(eventCaptor.capture());
        assertThat(eventCaptor.getValue().orderId()).isEqualTo(event.orderId());
        assertThat(eventCaptor.getValue().correlationId()).isEqualTo(event.correlationId());
        verify(channel).basicAck(DELIVERY_TAG, false);
        verify(channel, never()).basicNack(anyLong(), anyBoolean(), anyBoolean());
    }

    @Test
    void onOrderCreated_successWithDuplicateSkip_shouldAckWithoutPublish() throws Exception {
        OrderCreatedEvent event = event();
        // идемпотентный skip: processOrderCreated вернул null —
        // PaymentCompleted повторно НЕ публикуем
        when(paymentService.processOrderCreated(event)).thenReturn(null);

        listener.onOrderCreated(message(event, 1), channel);

        verify(paymentEvents, never()).publishPaymentCompleted(any());
        verify(channel).basicAck(DELIVERY_TAG, false);
        verify(channel, never()).basicNack(anyLong(), anyBoolean(), anyBoolean());
    }

    @Test
    void onOrderCreated_transientWithRetriesLeft_shouldPublishRetryCopyAndAck() throws Exception {
        OrderCreatedEvent event = event();
        doThrow(new TransientException("payment gateway unavailable"))
                .when(paymentService).processOrderCreated(event);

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
                .when(paymentService).processOrderCreated(event);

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
                .when(paymentService).processOrderCreated(event);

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
                .when(paymentService).processOrderCreated(event);

        listener.onOrderCreated(message(event, 0), channel);

        verify(channel).basicNack(DELIVERY_TAG, false, false);
        verify(channel, never()).basicAck(anyLong(), anyBoolean());
        verify(confirmingPublisher, never()).publish(anyString(), anyString(), any(Message.class), anyString());
    }

    @Test
    void onOrderCreated_unexpectedError_shouldGoToDlq() throws Exception {
        OrderCreatedEvent event = event();
        doThrow(new IllegalStateException("unexpected bug"))
                .when(paymentService).processOrderCreated(event);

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
                .when(paymentEvents).publishPaymentCompleted(any());
        when(paymentService.processOrderCreated(event)).thenReturn(completedPayment(event.orderId()));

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
                .when(paymentService).processOrderCreated(event);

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
        verify(paymentService, never()).processOrderCreated(any());
        verify(paymentEvents, never()).publishPaymentCompleted(any());
        verify(confirmingPublisher, never()).publish(anyString(), anyString(), any(Message.class), anyString());
    }

    // ==================== Этап 9: correlationId (MDC) ====================

    @AfterEach
    void cleanMdc() {
        CorrelationContext.end();
    }

    private OrderCreatedListener listenerWithMetrics() {
        return new OrderCreatedListener(
                paymentService, confirmingPublisher, paymentEvents, objectMapper,
                new MqProperties(),
                new ConsumerMetrics(new SimpleMeterRegistry(), "payment-service"));
    }

    @Test
    void onOrderCreated_amqpCorrelationHeader_mdcSetDuringProcessing_clearedAfter()
            throws Exception {
        OrderCreatedEvent event = event();
        Payment completed = completedPayment(event.orderId());

        Message message = message(event, 0);
        message.getMessageProperties()
                .setHeader(RabbitConstants.CORRELATION_ID_HEADER, "cid-rabbit");

        java.util.concurrent.atomic.AtomicReference<String> during =
                new java.util.concurrent.atomic.AtomicReference<>();
        // перехватываем MDC «изнутри» обработки: сервис видит тот же тред
        org.mockito.Mockito.doAnswer(inv -> {
            during.set(CorrelationContext.current());
            return completed;
        }).when(paymentService).processOrderCreated(event);

        listenerWithMetrics().onOrderCreated(message, channel);

        assertThat(during.get()).as("MDC держит cid из AMQP-заголовка")
                .isEqualTo("cid-rabbit");
        assertThat(CorrelationContext.current())
                .as("MDC очищен после обработки (поток переиспользуется)")
                .isNull();
    }

    @Test
    void onOrderCreated_noHeader_fallbackToEventCorrelationIdInJson() throws Exception {
        OrderCreatedEvent event = event(); // correlationId = "corr-1" в JSON

        java.util.concurrent.atomic.AtomicReference<String> during =
                new java.util.concurrent.atomic.AtomicReference<>();
        org.mockito.Mockito.doAnswer(inv -> {
            during.set(CorrelationContext.current());
            return null;
        }).when(paymentService).processOrderCreated(event);

        listenerWithMetrics().onOrderCreated(message(event, 0), channel);

        assertThat(during.get()).as("fallback — поле JSON (корневой конверт)")
                .isEqualTo("corr-1");
    }

    @Test
    void onOrderCreated_errorPath_mdcStillCleared() throws Exception {
        OrderCreatedEvent event = event();
        when(paymentService.processOrderCreated(event))
                .thenThrow(new NonRetryableException("bad payload"));

        Message message = message(event, 0);
        message.getMessageProperties()
                .setHeader(RabbitConstants.CORRELATION_ID_HEADER, "cid-err");

        listenerWithMetrics().onOrderCreated(message, channel);

        verify(channel).basicNack(DELIVERY_TAG, false, false);
        assertThat(CorrelationContext.current()).as("MDC очищен и после DLQ").isNull();
    }
}
