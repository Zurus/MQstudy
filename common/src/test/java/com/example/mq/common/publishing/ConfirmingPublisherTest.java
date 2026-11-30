package com.example.mq.common.publishing;

import com.example.mq.common.MqProperties;
import com.example.mq.common.errors.EventPublishException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.ConfirmListener;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.amqp.AmqpConnectException;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Unit-тесты publisher confirms (этап 3): ConfirmingPublisher на моках AMQP-канала.
 *
 * Сценарии:
 *  - брокер подтвердил (ack) -> публикация успешна;
 *  - брокер отклонил (nack) -> EventPublishException;
 *  - подтверждения не пришло (таймаут) -> EventPublishException;
 *  - брокер недоступен -> EventPublishException;
 *  - сообщение уходит как JSON, persistent.
 */
@ExtendWith(MockitoExtension.class)
class ConfirmingPublisherTest {

    @Mock
    private ConnectionFactory connectionFactory;

    @Mock
    private org.springframework.amqp.rabbit.connection.Connection connection;

    @Mock
    private Channel channel;

    private ConfirmingPublisher publisher;

    @BeforeEach
    void setUp() {
        publisher = new ConfirmingPublisher(
                connectionFactory,
                new MqProperties(), // confirm-timeout = 5s по умолчанию
                new ObjectMapper().registerModule(new JavaTimeModule()));
    }

    /** «Брокер на месте»: соединение и канал создаются. */
    private void wireBroker() throws Exception {
        when(connectionFactory.createConnection()).thenReturn(connection);
        when(connection.createChannel(anyBoolean())).thenReturn(channel);
    }

    @Test
    void publish_whenBrokerConfirms_shouldSucceed() throws Exception {
        wireBroker();
        when(channel.getNextPublishSeqNo()).thenReturn(7L);
        when(channel.waitForConfirms(5000L)).thenReturn(true);

        assertThatCode(() -> publisher.publish(
                "orders.exchange", "order.created", "OrderCreated test", Map.of("a", 1)))
                .doesNotThrowAnyException();

        // весь протокол confirms на месте:
        // confirmSelect -> publish (с seq) -> ожидание подтверждения
        verify(channel).confirmSelect();
        verify(channel).basicPublish(eq("orders.exchange"), eq("order.created"),
                any(AMQP.BasicProperties.class), any(byte[].class));
        verify(channel).waitForConfirms(5000L);
    }

    @Test
    void publish_whenBrokerNacks_shouldThrowEventPublishException() throws Exception {
        wireBroker();
        when(channel.getNextPublishSeqNo()).thenReturn(7L);
        // nack приходит асинхронно — симулируем через listener,
        // который ConfirmingPublisher вешает на канал
        doAnswer(inv -> {
            ConfirmListener listener = inv.getArgument(0);
            listener.handleNack(7L, false);
            return null;
        }).when(channel).addConfirmListener(any(ConfirmListener.class));
        when(channel.waitForConfirms(5000L)).thenReturn(true);

        assertThatThrownBy(() -> publisher.publish(
                "orders.exchange", "order.created", "OrderCreated test", Map.of("a", 1)))
                .isInstanceOf(EventPublishException.class)
                .hasMessageContaining("nack")
                .hasMessageContaining("7");
    }

    @Test
    void publish_whenConfirmTimesOut_shouldThrowEventPublishException() throws Exception {
        wireBroker();
        when(channel.getNextPublishSeqNo()).thenReturn(9L);
        when(channel.waitForConfirms(5000L)).thenReturn(false);

        assertThatThrownBy(() -> publisher.publish(
                "orders.exchange", "order.created", "OrderCreated test", Map.of("a", 1)))
                .isInstanceOf(EventPublishException.class)
                .hasMessageContaining("таймаут");
    }

    @Test
    void publish_whenBrokerUnavailable_shouldThrowEventPublishException() throws Exception {
        when(connectionFactory.createConnection())
                .thenThrow(new AmqpConnectException(new java.io.IOException("connection refused")));

        assertThatThrownBy(() -> publisher.publish(
                "orders.exchange", "order.created", "OrderCreated test", Map.of("a", 1)))
                .isInstanceOf(EventPublishException.class)
                .hasMessageContaining("connection refused");
    }

    @Test
    void publish_shouldSendJsonPersistentBody() throws Exception {
        wireBroker();
        when(channel.getNextPublishSeqNo()).thenReturn(1L);
        when(channel.waitForConfirms(5000L)).thenReturn(true);

        publisher.publish("orders.exchange", "order.created", "OrderCreated test",
                Map.of("a", 1));

        ArgumentCaptor<AMQP.BasicProperties> props = ArgumentCaptor.forClass(AMQP.BasicProperties.class);
        ArgumentCaptor<byte[]> body = ArgumentCaptor.forClass(byte[].class);
        verify(channel).basicPublish(eq("orders.exchange"), eq("order.created"),
                props.capture(), body.capture());

        assertThat(props.getValue().getContentType()).isEqualTo("application/json");
        // AMQP: deliveryMode 2 = persistent
        assertThat(props.getValue().getDeliveryMode()).isEqualTo(2);
        assertThat(new String(body.getValue())).contains("\"a\":1");
    }
}
