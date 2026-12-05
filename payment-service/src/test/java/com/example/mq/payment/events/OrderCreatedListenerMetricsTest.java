package com.example.mq.payment.events;

import com.example.mq.common.MqProperties;
import com.example.mq.common.OrderCreatedEvent;
import com.example.mq.common.RabbitConstants;
import com.example.mq.common.errors.NonRetryableException;
import com.example.mq.common.errors.TransientException;
import com.example.mq.common.metrics.ConsumerMetrics;
import com.example.mq.common.publishing.ConfirmingPublisher;
import com.example.mq.payment.domain.Payment;
import com.example.mq.payment.service.PaymentService;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.rabbitmq.client.Channel;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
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
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Этап 8E: OrderCreatedListener (RabbitMQ) пишет метрики:
 *
 *  - успешная обработка -> mq.consumer.process.time{result=success} (timer) —
 *    при искусственном замедлении (PaymentSimulator.slowDown) таймер реально
 *    отражает увеличенное время (см. load-сценарий);
 *  - transient, есть попытки -> retry в retry-очередь -> mq.consumer.retries++,
 *    текущая доставка закрывается как success (переложили — не ошибка);
 *  - transient, исчерпаны -> DLQ -> mq.consumer.errors{type=retry_exhausted}++;
 *  - non-retryable -> DLQ -> mq.consumer.errors{type=non_retryable}++;
 *  - poison JSON -> DLQ -> mq.consumer.errors{type=poison}++.
 */
@ExtendWith(MockitoExtension.class)
class OrderCreatedListenerMetricsTest {

    @Mock
    private PaymentService paymentService;

    @Mock
    private ConfirmingPublisher confirmingPublisher;

    @Mock
    private PaymentEventPublisher paymentEvents;

    @Mock
    private Channel channel;

    private ObjectMapper objectMapper;
    private SimpleMeterRegistry registry;
    private ConsumerMetrics metrics;
    private OrderCreatedListener listener;

    private static final long DELIVERY_TAG = 7L;

    @BeforeEach
    void setUp() {
        objectMapper = new ObjectMapper().registerModule(new JavaTimeModule());
        registry = new SimpleMeterRegistry();
        metrics = new ConsumerMetrics(registry, "payment-service");
        listener = new OrderCreatedListener(
                paymentService, confirmingPublisher, paymentEvents, objectMapper,
                new MqProperties(), metrics);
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
    void success_recordsProcessingTimerWithoutErrors() throws Exception {
        Payment payment = Payment.start(UUID.randomUUID(), new BigDecimal("100.00"));
        payment.complete();
        when(paymentService.processOrderCreated(any())).thenReturn(payment);

        listener.onOrderCreated(message(event(), 0), channel);

        Timer timer = registry.get("mq.consumer.process.time")
                .tags("event-type", "OrderCreated", "result", "success").timer();
        assertThat(timer.count()).isEqualTo(1);
        assertThat(metrics.totalErrors()).isZero();
        assertThat(metrics.totalRetries()).isZero();
        verify(channel).basicAck(DELIVERY_TAG, false);
    }

    @Test
    void transientWithRetriesLeft_recordsRetryCounter_andClosesAsSuccess() throws Exception {
        when(paymentService.processOrderCreated(any()))
                .thenThrow(new TransientException("gateway down"));

        listener.onOrderCreated(message(event(), 0), channel);

        // retry-попытка зафиксирована в метрике
        assertThat(metrics.totalRetries()).isEqualTo(1);
        assertThat(registry.get("mq.consumer.retries")
                .tags("service", "payment-service").counter().count()).isEqualTo(1);
        // текущая доставка — success (сообщение переложено в retry-очередь)
        Timer timer = registry.get("mq.consumer.process.time")
                .tags("result", "success").timer();
        assertThat(timer.count()).isEqualTo(1);
        // ошибок ещё нет
        assertThat(metrics.totalErrors()).isZero();
        verify(channel).basicAck(DELIVERY_TAG, false); // оригинал ack'нут
        verify(channel, never()).basicNack(anyLong(), anyBoolean(), anyBoolean());
    }

    @Test
    void transientRetriesExhausted_recordsErrorCounter_retryExhausted() throws Exception {
        when(paymentService.processOrderCreated(any()))
                .thenThrow(new TransientException("gateway down"));

        // attempt = maxRetries (3) -> повторять нечем, DLQ
        listener.onOrderCreated(message(event(), 3), channel);

        assertThat(metrics.totalErrors()).isEqualTo(1);
        assertThat(metrics.errorRatePerMinute()).isEqualTo(1);
        assertThat(registry.get("mq.consumer.errors")
                .tags("type", "retry_exhausted").counter().count()).isEqualTo(1);
        verify(channel).basicNack(DELIVERY_TAG, false, false);
    }

    @Test
    void nonRetryable_recordsErrorCounter_nonRetryable() throws Exception {
        when(paymentService.processOrderCreated(any()))
                .thenThrow(new NonRetryableException("declined"));

        listener.onOrderCreated(message(event(), 0), channel);

        assertThat(metrics.totalErrors()).isEqualTo(1);
        assertThat(registry.get("mq.consumer.errors")
                .tags("type", "non_retryable").counter().count()).isEqualTo(1);
        verify(channel).basicNack(DELIVERY_TAG, false, false);
    }

    @Test
    void poisonJson_recordsErrorCounter_poison() throws Exception {
        Message broken = MessageBuilder.withBody("not-a-json{".getBytes())
                .setContentType("application/json").build();
        broken.getMessageProperties().setDeliveryTag(DELIVERY_TAG);

        listener.onOrderCreated(broken, channel);

        assertThat(metrics.totalErrors()).isEqualTo(1);
        assertThat(registry.get("mq.consumer.errors")
                .tags("type", "poison").counter().count()).isEqualTo(1);
        verify(channel).basicNack(DELIVERY_TAG, false, false);
    }

    @Test
    void dbFailure_isTransientAndRecordedAsRetry() throws Exception {
        when(paymentService.processOrderCreated(any()))
                .thenThrow(new CannotAcquireLockException("lock timeout"));

        listener.onOrderCreated(message(event(), 0), channel);

        assertThat(metrics.totalRetries()).isEqualTo(1);
        assertThat(metrics.totalErrors()).isZero();
        verify(channel).basicAck(DELIVERY_TAG, false);
    }
}
