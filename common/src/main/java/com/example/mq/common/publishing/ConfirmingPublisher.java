package com.example.mq.common.publishing;

import com.example.mq.common.EventEnvelopeCodec;
import com.example.mq.common.MqProperties;
import com.example.mq.common.RabbitConstants;
import com.example.mq.common.errors.EventPublishException;
import com.example.mq.common.metrics.ProducerMetrics;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.ConfirmListener;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageDeliveryMode;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;

import java.io.IOException;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Публикатор с publisher confirms (этап 3).
 *
 * <p>Что такое publisher confirms: механизм AMQP-протокола (confirm select mode).
 * Канал, на котором включено {@code channel.confirmSelect()}, присваивает каждому
 * опубликованному сообщению порядковый номер (sequence number), а брокер ПОСЛЕ
 * того, как действительно принял сообщение (пробросил в exchange, сохранил на диск
 * для persistent-сообщений), шлёт издателям ack (или nack) на этот номер.
 * Публикация считается успешной ТОЛЬКО после подтверждения брокера.
 *
 * <p>Реализуем напрямую на {@link Channel} из amqp-client (без высокоуровневой
 * обёртки Spring):
 * <pre>
 *   channel.confirmSelect();
 *   long seq = channel.getNextPublishSeqNo();
 *   channel.basicPublish(exchange, routingKey, props, body);
 *   boolean ok = channel.waitForConfirms(timeout);  // ждём ack/nack по seq
 * </pre>
 *
 * <p>Результаты:
 * <ul>
 *   <li>ack от брокера → публикация успешна;</li>
 *   <li>nack → {@link EventPublishException} (брокер получил, но не смог обработать);</li>
 *   <li>таймаут ожидания подтверждения → {@link EventPublishException};</li>
 *   <li>не удалось подключиться/записать → {@link EventPublishException}.</li>
 * </ul>
 *
 * <p>Важно: событие, не получившее подтверждение, НЕ считается доставленным —
 * вызывающий код обязан обработать {@link EventPublishException}
 * (лог + явный сбой операции; «тихой» потери события нет).
 * Полное решение «сохранить событие в БД вместе с заказом» — outbox (этап 5).
 *
 * <p>Этап 9: публикация события, у которого есть correlationId
 * (EventEnvelopeCodec.HasEventMeta), получает AMQP-заголовок
 * {@code correlationId} (RabbitConstants.CORRELATION_ID_HEADER) — consumer
 * видит сквозной id сценария даже до разбора JSON (логи/MDC).
 *
 * <p>На каждую публикацию открывается своё соединение и канал — для учебного
 * проекта это прозрачнее пулинга и позволяет тестам работать с простыми моками.
 */
public class ConfirmingPublisher {

    private static final Logger log = LoggerFactory.getLogger(ConfirmingPublisher.class);

    private final ConnectionFactory connectionFactory;
    private final MqProperties properties;
    private final ObjectMapper objectMapper;
    /** Этап 9: метрика «отправлено и подтверждено» (mq.producer.messages.sent); может быть null (тесты). */
    private final ProducerMetrics producerMetrics;

    public ConfirmingPublisher(ConnectionFactory connectionFactory,
                               MqProperties properties,
                               ObjectMapper objectMapper) {
        this(connectionFactory, properties, objectMapper, null);
    }

    /** Этап 9: конструктор с метриками продюсера (бэны RabbitConfig). */
    public ConfirmingPublisher(ConnectionFactory connectionFactory,
                               MqProperties properties,
                               ObjectMapper objectMapper,
                               ProducerMetrics producerMetrics) {
        this.connectionFactory = connectionFactory;
        this.properties = properties;
        this.objectMapper = objectMapper;
        this.producerMetrics = producerMetrics;
    }

    /** Публикация домена-события как JSON (persistent — переживёт рестарт брокера). */
    public void publish(String exchange, String routingKey, String description, Object event) {
        byte[] body;
        try {
            body = objectMapper.writeValueAsBytes(event);
        } catch (JsonProcessingException e) {
            throw new EventPublishException("Не удалось сериализовать событие " + description, e);
        }
        MessageProperties messageProperties = new MessageProperties();
        messageProperties.setContentType("application/json");
        messageProperties.setDeliveryMode(MessageDeliveryMode.PERSISTENT);
        // Этап 9: сквозной id сценария в AMQP-заголовке (fallback — поле JSON)
        String correlationId = event instanceof EventEnvelopeCodec.HasEventMeta meta
                ? meta.correlationId() : null;
        if (correlationId != null && !correlationId.isBlank()) {
            messageProperties.setHeader(RabbitConstants.CORRELATION_ID_HEADER, correlationId);
        }
        publish(exchange, routingKey, new Message(body, messageProperties), description);
    }

    /**
     * Публикация готового сообщения (используется и для retry-копий).
     * Бросает {@link EventPublishException}, если брокер не подтвердил публикацию.
     */
    public void publish(String exchange, String routingKey, Message message, String description) {
        long seq = -1;
        try (org.springframework.amqp.rabbit.connection.Connection connection
                     = connectionFactory.createConnection();
             Channel channel = connection.createChannel(false)) {

            channel.confirmSelect();

            // nack ловим асинхронным слушателем: waitForConfirms() возвращает true
            // и при ack, и при nack — различить можно только по listener'у.
            AtomicLong nackedSeq = new AtomicLong(-1);
            channel.addConfirmListener(new ConfirmListener() {
                @Override
                public void handleAck(long sequenceNumber, boolean multiple) throws IOException {
                    // ack — ожидаем в waitForConfirms()
                }

                @Override
                public void handleNack(long sequenceNumber, boolean multiple) throws IOException {
                    nackedSeq.set(sequenceNumber);
                }
            });

            seq = channel.getNextPublishSeqNo();
            channel.basicPublish(exchange, routingKey, toAmqpProperties(message), message.getBody());

            long timeoutMs = properties.getConfirmTimeout().toMillis();
            boolean allConfirmed = channel.waitForConfirms(timeoutMs);

            if (!allConfirmed) {
                throw new EventPublishException("Публикация " + description
                        + " НЕ подтверждена брокером: таймаут ожидания " + properties.getConfirmTimeout()
                        + " (seq=" + seq + ")");
            }
            if (nackedSeq.get() != -1) {
                throw new EventPublishException("Публикация " + description
                        + " отклонена брокером (nack, seq=" + nackedSeq.get() + ")");
            }

            log.info("Брокер ПОДТВЕРДИЛ публикацию (seq={}): {} -> {} [{}]",
                    seq, exchange, routingKey, description);
            // Этап 9: «отправлено» растёт ТОЛЬКО после подтверждения брокера
            if (producerMetrics != null) {
                producerMetrics.recordSent(exchange);
            }
        } catch (EventPublishException e) {
            throw e;
        } catch (TimeoutException e) {
            throw new EventPublishException("Публикация " + description
                    + " НЕ подтверждена брокером: таймаут ожидания (seq=" + seq + ")", e);
        } catch (Exception e) {
            throw new EventPublishException("Публикация " + description
                    + " не удалась (broker недоступен?): " + e.getMessage(), e);
        }
    }

    /**
     * Перевод Spring MessageProperties в AMQP BasicProperties для raw basicPublish:
     * deliveryMode AMQP: 1 = transient, 2 = persistent.
     */
    private static AMQP.BasicProperties toAmqpProperties(Message message) {
        var p = message.getMessageProperties();
        return new AMQP.BasicProperties.Builder()
                .contentType(p.getContentType())
                .deliveryMode(p.getDeliveryMode() == MessageDeliveryMode.PERSISTENT ? 2 : 1)
                .expiration(p.getExpiration())
                .headers(p.getHeaders())
                .build();
    }
}
