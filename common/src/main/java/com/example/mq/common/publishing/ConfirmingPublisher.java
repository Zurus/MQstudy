package com.example.mq.common.publishing;

import com.example.mq.common.MqProperties;
import com.example.mq.common.metrics.ProducerMetrics;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;

/**
 * ЗАГЛУШКА (ветка learn, P3): публикация в RabbitMQ через AMQP-канал
 * (publisher confirms) вырезана — реализуется в задаче 01 (RabbitFirstMessage),
 * механизм confirms — в задаче 08 (RabbitReliability).
 *
 * <p>Эталон (тег reference/v1.0):
 * <pre>git show reference/v1.0:common/src/main/java/com/example/mq/common/publishing/ConfirmingPublisher.java</pre>
 *
 * <p>Как работало: на каждую публикацию — новое соединение и канал,
 * {@code channel.confirmSelect()}, {@code basicPublish(..., persistent=true)},
 * {@code waitForConfirms(timeout)}; ack/nack мапятся в
 * {@link com.example.mq.common.errors.EventPublishException}.
 * Заголовок correlationId — задача 23 (P5).
 *
 * <p>Бёны ConfirmingPublisher объявлялись в RabbitConfig каждого сервиса
 * (order/payment/inventory) — вместе с реализацией вернутся в задачах 01/03.
 */
public class ConfirmingPublisher {

    private final ConnectionFactory connectionFactory;
    private final MqProperties properties;
    private final ObjectMapper objectMapper;
    private final ProducerMetrics producerMetrics;

    public ConfirmingPublisher(ConnectionFactory connectionFactory,
                               MqProperties properties,
                               ObjectMapper objectMapper) {
        this(connectionFactory, properties, objectMapper, null);
    }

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
        throw new UnsupportedOperationException(
                "задача 01: публикация события в RabbitMQ не реализована"
                        + " (publisher confirms — задача 08)");
    }

    /**
     * Публикация готового сообщения (используется и для retry-копий).
     * Бросает {@link com.example.mq.common.errors.EventPublishException},
     * если брокер не подтвердил публикацию.
     */
    public void publish(String exchange, String routingKey, Message message, String description) {
        throw new UnsupportedOperationException(
                "задача 01: публикация сообщения в RabbitMQ не реализована"
                        + " (publisher confirms — задача 08)");
    }
}
