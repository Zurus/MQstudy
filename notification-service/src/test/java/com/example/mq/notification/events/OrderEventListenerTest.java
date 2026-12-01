package com.example.mq.notification.events;

import com.example.mq.common.OrderCreatedEvent;
import com.example.mq.common.OrderPaidEvent;
import com.example.mq.common.PaymentCompletedEvent;
import com.example.mq.common.RabbitConstants;
import com.example.mq.notification.service.NotificationLog;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageBuilder;
import org.springframework.amqp.core.MessageProperties;

import java.math.BigDecimal;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.groups.Tuple.tuple;

/**
 * Unit-тесты OrderEventListener (этап 4): полиглотная очередь — разные типы
 * событий в ОДНОЙ очереди различаются по заголовку __TypeId__.
 */
class OrderEventListenerTest {

    private final ObjectMapper objectMapper = new ObjectMapper()
            .registerModule(new JavaTimeModule())
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
    private NotificationLog notifications;
    private OrderEventListener listener;

    @BeforeEach
    void setUp() {
        notifications = new NotificationLog();
        listener = new OrderEventListener(objectMapper, notifications);
    }

    /** Имитирует, что Jackson2JsonMessageConverter опубликовал событие в очередь. */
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
    void onMessage_orderCreated_shouldNotify() throws Exception {
        UUID orderId = UUID.randomUUID();
        OrderCreatedEvent event = OrderCreatedEvent.forOrder(orderId, "customer-7",
                new BigDecimal("10.00"), "corr-nc1");

        listener.onMessage(messageAs(event));

        assertThat(notifications.all())
                .extracting(NotificationLog.Notification::kind,
                        NotificationLog.Notification::orderId)
                .containsExactly(tuple("ORDER_CREATED", orderId));
        assertThat(notifications.all().get(0).correlationId()).isEqualTo("corr-nc1");
    }

    @Test
    void onMessage_orderPaid_shouldNotify() throws Exception {
        UUID orderId = UUID.randomUUID();
        OrderPaidEvent event = OrderPaidEvent.forOrder(orderId, new BigDecimal("10.00"), "corr-nc2");

        listener.onMessage(messageAs(event));

        assertThat(notifications.all())
                .extracting(NotificationLog.Notification::kind)
                .containsExactly("ORDER_PAID");
    }

    @Test
    void onMessage_mixedEvents_shouldHandleBothInSameQueue() throws Exception {
        UUID createdId = UUID.randomUUID();
        UUID paidId = UUID.randomUUID();
        listener.onMessage(messageAs(OrderCreatedEvent.forOrder(
                createdId, "c", new BigDecimal("1.00"), "x")));
        listener.onMessage(messageAs(OrderPaidEvent.forOrder(
                paidId, new BigDecimal("1.00"), "x")));
        listener.onMessage(messageAs(OrderCreatedEvent.forOrder(
                createdId, "c", new BigDecimal("1.00"), "x")));

        assertThat(notifications.all())
                .extracting(NotificationLog.Notification::kind,
                        NotificationLog.Notification::orderId)
                .containsExactly(
                        tuple("ORDER_CREATED", createdId),
                        tuple("ORDER_PAID", paidId),
                        tuple("ORDER_CREATED", createdId));
    }

    @Test
    void onMessage_foreignEvent_shouldNotCrashConsumer() {
        // PaymentCompleted в эту очередь НЕ маршрутизируется, но consumer не должен падать
        PaymentCompletedEvent foreign = PaymentCompletedEvent.forPayment(
                UUID.randomUUID(), UUID.randomUUID(), new BigDecimal("1.00"), "x");

        assertThatCode(() -> listener.onMessage(messageAs(foreign))).doesNotThrowAnyException();
        assertThat(notifications.all()).isEmpty();
    }

    @Test
    void onMessage_poisonBody_shouldNotCrashConsumer() {
        Message poison = MessageBuilder.withBody("not-a-json".getBytes()).build();

        assertThatCode(() -> listener.onMessage(poison)).doesNotThrowAnyException();
        assertThat(notifications.all()).isEmpty();
    }
}
