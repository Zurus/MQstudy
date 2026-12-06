package com.example.mq.order.events;

import com.example.mq.common.RabbitConstants;
import com.example.mq.common.observation.CorrelationContext;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.rabbitmq.client.Channel;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.util.List;
import java.util.Map;

/**
 * Обработчик dead-letter queue (этап 3).
 *
 * Сюда попадают сообщения:
 * <ul>
 *   <li>отклонённые без requeue: non-retryable ошибка, poison message;</li>
 *   <li>после исчерпания retry (последний basicNack requeue=false).</li>
 * </ul>
 *
 * На этом этапе обработчик ЛОГИРУЕТ сообщение (с x-death: причина смерти,
 * исходный exchange/routing key, счётчик попыток) и ack'ит — дальше человек
 * разбирает причину и вручную републикует (исправленное) событие или
 * признаёт его мусором. Автоматическая обработка DLQ — не цель этапа 3.
 * В Kafka-режиме (этап 5) аналог — KafkaDeadLetterListener.
 */
@Component
@ConditionalOnProperty(prefix = "app.rabbitmq", name = "enabled", havingValue = "true", matchIfMissing = true)
public class DeadLetterListener {

    private static final Logger log = LoggerFactory.getLogger(DeadLetterListener.class);

    private final ObjectMapper objectMapper;

    public DeadLetterListener(ObjectMapper objectMapper) {
        this.objectMapper = objectMapper;
    }

    @RabbitListener(queues = RabbitConstants.DLQ, id = RabbitConstants.DLQ, ackMode = "MANUAL")
    public void onDeadLetter(Message message, Channel channel) throws IOException {
        // Этап 9: correlationId в MDC — строка DLQ-лога получает [cid:...]
        CorrelationContext.begin(CorrelationContext.fromRabbit(message));
        try {
            onDeadLetterInternal(message, channel);
        } finally {
            CorrelationContext.end();
        }
    }

    private void onDeadLetterInternal(Message message, Channel channel) throws IOException {
        long deliveryTag = message.getMessageProperties().getDeliveryTag();
        Map<String, Object> headers = message.getMessageProperties().getHeaders();

        // x-death: список «смертей» сообщения; последняя запись — текущая причина
        Object deathObj = headers.get("x-death");
        String reason = "?";
        String originalExchange = "?";
        String originalRoutingKey = "?";
        if (deathObj instanceof List<?> deaths && !deaths.isEmpty()
                && deaths.get(deaths.size() - 1) instanceof Map<?, ?> death) {
            reason = String.valueOf(death.get("reason"));
            originalExchange = String.valueOf(death.get("exchange"));
            originalRoutingKey = String.valueOf(death.get("routing-key"));
        }

        Map<?, ?> body = safeParseBody(message);
        log.error("DLQ: dead letter in {}: reason={}, originalExchange={}, originalRoutingKey={}, "
                        + "x-retry-count={}, eventId={}, orderId={}, correlationId={}. "
                        + "Investigate and re-publish or discard manually. Body: {}",
                RabbitConstants.DLQ, reason, originalExchange, originalRoutingKey,
                headers.get(RabbitConstants.RETRY_COUNT_HEADER),
                body.get("eventId"), body.get("orderId"), body.get("correlationId"),
                new String(message.getBody()));

        // обработали (записали в лог) — ack, иначе DLQ сам будет бесконечно повторять
        channel.basicAck(deliveryTag, false);
    }

    @SuppressWarnings("unchecked")
    private Map<?, ?> safeParseBody(Message message) {
        try {
            return objectMapper.readValue(message.getBody(), Map.class);
        } catch (Exception e) {
            return Map.of();
        }
    }
}
