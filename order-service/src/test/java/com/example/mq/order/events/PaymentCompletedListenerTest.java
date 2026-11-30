package com.example.mq.order.events;

import com.example.mq.common.MqProperties;
import com.example.mq.common.PaymentCompletedEvent;
import com.example.mq.common.RabbitConstants;
import com.example.mq.common.errors.EventPublishException;
import com.example.mq.common.errors.NonRetryableException;
import com.example.mq.common.errors.TransientException;
import com.example.mq.common.publishing.ConfirmingPublisher;
import com.example.mq.order.service.OrderService;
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
 * Unit-тесты таблицы ошибок consumer'а (этап 3): PaymentCompletedListener.
 *
 * Проверка решений «куда идёт сообщение» на уровне listener'а (моки):
 *  - успех                    -> basicAck;
 *  - TransientException,
 *    есть попытки             -> копия в retry-очередь (x-retry-count++, TTL),
 *                                оригинал basicAck;
 *  - TransientException,
 *    попытки исчерпаны        -> basicNack(requeue=false) -> DLQ;
 *  - NonRetryableException    -> сразу basicNack(requeue=false) -> DLQ;
 *  - unexpected Exception     -> сразу basicNack(requeue=false) -> DLQ;
 *  - EventPublishException
 *    (своё событие не подтверждено)
 *                             -> как transient (retry);
 *  - DataAccessException
 *    (БД временно недоступна)
 *                             -> как transient (retry);
 *  - poison (битый JSON)      -> сразу basicNack(requeue=false) -> DLQ.
 */
@ExtendWith(MockitoExtension.class)
class PaymentCompletedListenerTest {

    @Mock
    private OrderService orderService;

    @Mock
    private ConfirmingPublisher confirmingPublisher;

    @Mock
    private Channel channel;

    private ObjectMapper objectMapper;
    private PaymentCompletedListener listener;

    private static final long DELIVERY_TAG = 42L;

    @BeforeEach
    void setUp() {
        objectMapper = new ObjectMapper().registerModule(new JavaTimeModule());
        listener = new PaymentCompletedListener(
                orderService, confirmingPublisher, objectMapper, new MqProperties());
    }

    private Message message(PaymentCompletedEvent event, int retryCount) throws Exception {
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

    private PaymentCompletedEvent event() {
        return PaymentCompletedEvent.forPayment(
                UUID.randomUUID(), UUID.randomUUID(), new BigDecimal("100.00"), "corr-1");
    }

    @Test
    void onPaymentCompleted_success_shouldAck() throws Exception {
        PaymentCompletedEvent event = event();

        listener.onPaymentCompleted(message(event, 0), channel);

        verify(orderService).handlePaymentCompleted(event);
        verify(channel).basicAck(DELIVERY_TAG, false);
        verify(channel, never()).basicNack(anyLong(), anyBoolean(), anyBoolean());
        verify(confirmingPublisher, never()).publish(anyString(), anyString(), any(Message.class), anyString());
    }

    @Test
    void onPaymentCompleted_transientWithRetriesLeft_shouldPublishRetryCopyAndAck() throws Exception {
        PaymentCompletedEvent event = event();
        doThrow(new TransientException("db temporarily unavailable"))
                .when(orderService).handlePaymentCompleted(event);

        listener.onPaymentCompleted(message(event, 0), channel);

        // копия ушла в retry-очередь через основной exchange с retry-routing-key
        ArgumentCaptor<Message> retryMessage = ArgumentCaptor.forClass(Message.class);
        verify(confirmingPublisher).publish(
                eq(RabbitConstants.EXCHANGE),
                eq(RabbitConstants.PAYMENT_COMPLETED_RETRY_ROUTING_KEY),
                retryMessage.capture(),
                anyString());

        // x-retry-count увеличен, TTL = backoff(0) = 1s
        Object retryCount = retryMessage.getValue().getMessageProperties()
                .getHeader(RabbitConstants.RETRY_COUNT_HEADER);
        assertThat(retryCount).isEqualTo(1);
        assertThat(retryMessage.getValue().getMessageProperties().getExpiration())
                .isEqualTo("1000");
        // тело не изменилось
        assertThat(new String(retryMessage.getValue().getBody()))
                .contains(event.eventId().toString());

        // оригинал ack'нут (переложить удалось), в DLQ не ушёл
        verify(channel).basicAck(DELIVERY_TAG, false);
        verify(channel, never()).basicNack(anyLong(), anyBoolean(), anyBoolean());
    }

    @Test
    void onPaymentCompleted_transientWithBackoff_shouldGrowDelay() throws Exception {
        PaymentCompletedEvent event = event();
        doThrow(new TransientException("db down"))
                .when(orderService).handlePaymentCompleted(event);

        // вторая попытка (x-retry-count=1): TTL = 2s
        listener.onPaymentCompleted(message(event, 1), channel);

        ArgumentCaptor<Message> retryMessage = ArgumentCaptor.forClass(Message.class);
        verify(confirmingPublisher).publish(
                eq(RabbitConstants.EXCHANGE),
                eq(RabbitConstants.PAYMENT_COMPLETED_RETRY_ROUTING_KEY),
                retryMessage.capture(),
                anyString());
        Object retryCount = retryMessage.getValue().getMessageProperties()
                .getHeader(RabbitConstants.RETRY_COUNT_HEADER);
        assertThat(retryCount).isEqualTo(2);
        assertThat(retryMessage.getValue().getMessageProperties().getExpiration())
                .isEqualTo("2000");
    }

    @Test
    void onPaymentCompleted_transientRetriesExhausted_shouldGoToDlq() throws Exception {
        PaymentCompletedEvent event = event();
        doThrow(new TransientException("db down"))
                .when(orderService).handlePaymentCompleted(event);

        // max-retries = 3: x-retry-count уже 3 -> больше повторять некуда
        listener.onPaymentCompleted(message(event, 3), channel);

        verify(channel).basicNack(DELIVERY_TAG, false, false);
        verify(channel, never()).basicAck(anyLong(), anyBoolean());
        verify(confirmingPublisher, never()).publish(anyString(), anyString(), any(Message.class), anyString());
    }

    @Test
    void onPaymentCompleted_nonRetryable_shouldGoToDlqImmediately() throws Exception {
        PaymentCompletedEvent event = event();
        doThrow(new NonRetryableException("business rule violated"))
                .when(orderService).handlePaymentCompleted(event);

        listener.onPaymentCompleted(message(event, 0), channel);

        verify(channel).basicNack(DELIVERY_TAG, false, false);
        verify(channel, never()).basicAck(anyLong(), anyBoolean());
        verify(confirmingPublisher, never()).publish(anyString(), anyString(), any(Message.class), anyString());
    }

    @Test
    void onPaymentCompleted_unexpectedError_shouldGoToDlq() throws Exception {
        PaymentCompletedEvent event = event();
        doThrow(new IllegalStateException("unexpected bug"))
                .when(orderService).handlePaymentCompleted(event);

        listener.onPaymentCompleted(message(event, 0), channel);

        verify(channel).basicNack(DELIVERY_TAG, false, false);
        verify(channel, never()).basicAck(anyLong(), anyBoolean());
    }

    @Test
    void onPaymentCompleted_eventPublishFailure_shouldBeTreatedAsTransient() throws Exception {
        PaymentCompletedEvent event = event();
        // сама обработка успешна, но подтвердить публикацию своего события не удалось —
        // значит, обработка НЕ завершена: retry, а не ack и не DLQ сразу
        doThrow(new EventPublishException("PaymentCompleted not confirmed by broker"))
                .when(orderService).handlePaymentCompleted(event);

        listener.onPaymentCompleted(message(event, 0), channel);

        verify(confirmingPublisher).publish(
                eq(RabbitConstants.EXCHANGE),
                eq(RabbitConstants.PAYMENT_COMPLETED_RETRY_ROUTING_KEY),
                any(Message.class),
                anyString());
        verify(channel).basicAck(DELIVERY_TAG, false);
        verify(channel, never()).basicNack(anyLong(), anyBoolean(), anyBoolean());
    }

    @Test
    void onPaymentCompleted_dataAccessException_shouldBeTreatedAsTransient() throws Exception {
        PaymentCompletedEvent event = event();
        // Spring оборачивает ошибки БД (timeout, lock, потеря соединения) в
        // DataAccessException: для consumer'а это transient -> retry
        doThrow(new CannotAcquireLockException("db lock timeout"))
                .when(orderService).handlePaymentCompleted(event);

        listener.onPaymentCompleted(message(event, 0), channel);

        verify(confirmingPublisher).publish(
                eq(RabbitConstants.EXCHANGE),
                eq(RabbitConstants.PAYMENT_COMPLETED_RETRY_ROUTING_KEY),
                any(Message.class),
                anyString());
        verify(channel).basicAck(DELIVERY_TAG, false);
        verify(channel, never()).basicNack(anyLong(), anyBoolean(), anyBoolean());
    }

    @Test
    void onPaymentCompleted_poisonMessage_shouldGoToDlqWithoutServiceCall() throws Exception {
        Message poison = MessageBuilder.withBody("this is not json {".getBytes())
                .setContentType("application/json")
                .build();
        poison.getMessageProperties().setDeliveryTag(DELIVERY_TAG);

        listener.onPaymentCompleted(poison, channel);

        verify(channel).basicNack(DELIVERY_TAG, false, false);
        verify(orderService, never()).handlePaymentCompleted(any());
        verify(confirmingPublisher, never()).publish(anyString(), anyString(), any(Message.class), anyString());
    }
}
