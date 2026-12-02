package com.example.mq.payment.events;

import com.example.mq.common.KafkaConstants;
import com.example.mq.common.MqProperties;
import com.example.mq.common.PaymentCompletedEvent;
import com.example.mq.common.errors.EventPublishException;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.util.concurrent.TimeUnit;

/**
 * Producer payment-service (этап 5, Kafka-путь): публикует
 * PaymentCompleted в topic {@code payments.events} с ключом orderId.
 *
 * <p>Ключ = orderId — все события одного заказа попадают в ОДНУ партицию
 * (murmur2(key) % N), и внутри партиции сохраняются FIFO: порядок событий
 * одного заказа гарантирован (см. README «Этап 5», раздел «key и порядок»).
 *
 * <p>Публикация считается успешной только после ответа брокера
 * ({@code acks=all}, {@code send().get(timeout)} — аналог publisher
 * confirms из RabbitMQ, этапа 3). Без ответа бросается
 * {@link EventPublishException} — и сообщение OrderCreated НЕ получит
 * ack (listener переправит его в retry/DLT). Защита от сценария
 * «платёж выполнен, а событие о нём потеряно» — та же, что в этапе 3.
 */
@Component
@ConditionalOnProperty(prefix = "app.kafka", name = "enabled", havingValue = "true")
public class KafkaPaymentEventPublisher {

    private static final Logger log = LoggerFactory.getLogger(KafkaPaymentEventPublisher.class);

    private final KafkaTemplate<String, String> kafka;
    private final ObjectMapper objectMapper;
    private final MqProperties properties;

    public KafkaPaymentEventPublisher(KafkaTemplate<String, String> kafka,
                                      ObjectMapper objectMapper,
                                      MqProperties properties) {
        this.kafka = kafka;
        this.objectMapper = objectMapper;
        this.properties = properties;
    }

    public void publishPaymentCompleted(PaymentCompletedEvent event) {
        String key = event.orderId().toString();
        String json;
        try {
            json = objectMapper.writeValueAsString(event);
        } catch (JsonProcessingException e) {
            // Непредвиденная ситуация: record сериализуется всегда.
            throw new EventPublishException("Cannot serialize PaymentCompleted "
                    + event.eventId() + " to JSON: " + e.getMessage(), e);
        }
        log.info("Publishing PaymentCompleted to Kafka {}: key={}, eventId={}, "
                        + "paymentId={}, correlationId={}",
                KafkaConstants.PAYMENTS_EVENTS_TOPIC, key, event.eventId(),
                event.paymentId(), event.correlationId());
        try {
            kafka.send(KafkaConstants.PAYMENTS_EVENTS_TOPIC, key, json)
                    .get(properties.getConfirmTimeout().toMillis(), TimeUnit.MILLISECONDS);
        } catch (Exception e) {
            // аналог «нет publisher confirm» из RabbitMQ: событие НЕ доставлено
            throw new EventPublishException("Kafka did not confirm PaymentCompleted "
                    + "publish to " + KafkaConstants.PAYMENTS_EVENTS_TOPIC + ": "
                    + e.getMessage(), e);
        }
    }
}
