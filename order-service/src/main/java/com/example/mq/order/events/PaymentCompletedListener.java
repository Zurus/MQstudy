package com.example.mq.order.events;

import com.example.mq.common.MqProperties;
import com.example.mq.common.PaymentCompletedEvent;
import com.example.mq.common.RabbitConstants;
import com.example.mq.common.errors.EventPublishException;
import com.example.mq.common.errors.NonRetryableException;
import com.example.mq.common.errors.TransientException;
import com.example.mq.common.metrics.ConsumerMetrics;
import com.example.mq.common.observation.CorrelationContext;
import com.example.mq.common.publishing.ConfirmingPublisher;
import com.example.mq.order.service.OrderService;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.rabbitmq.client.Channel;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageBuilder;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.dao.DataAccessException;
import org.springframework.stereotype.Component;

import java.io.IOException;

/**
 * Consumer order-service: слушает PaymentCompleted (этап 3: ack + retry + DLQ).
 *
 * <p>Manual acknowledgement: {@code basicAck} — ТОЛЬКО после успешной обработки.
 *
 * <p>Таблица обработки ошибок:
 * <ul>
 *   <li>успех → {@code basicAck};</li>
 *   <li>{@link TransientException} (например, шлюз/зависимость временно
 *       недоступна), {@link DataAccessException} (Spring-обёртка ошибок БД) или
 *       {@link EventPublishException} (опубликовать событие не удалось) и
 *       попытки остались → копия сообщения в retry-очередь с per-message TTL
 *       (exponential backoff), оригинал ack'ится; после TTL брокер вернёт
 *       сообщение в основную очередь;</li>
 *   <li>то же самое, но попытки исчерпаны →
 *       {@code basicNack(requeue=false)} → DLX → orders.dlq;</li>
 *   <li>{@link NonRetryableException} (повтор бессмыслен) или poison-сообщение
 *       (тело не читается) → сразу DLQ;</li>
 *   <li>любое другое исключение (неожиданный баг) → сразу DLQ.</li>
 * </ul>
 *
 * <p>Сообщение принимается сырым ({@link Message}): разбор JSON делаем сами,
 * чтобы «битое» сообщение ловилось здесь и уходило в DLQ с понятным логом,
 * а не с ошибкой конвертера в Spring-контейнере.
 *
 * <p><b>RabbitMQ-режим</b>: активен при {@code app.rabbitmq.enabled=true}
 * (дефолт); в Kafka-режиме его заменяет KafkaPaymentCompletedListener.
 *
 * <p>Этап 9: correlationId из AMQP-заголовка (fallback — поле JSON) попадает
 * в MDC на время обработки (логи несут [cid:...]); метрики mq.consumer.*
 * (received/processed/errors/retries + processing time) через ConsumerMetrics
 * (может быть null — упрощённые тесты).
 */
@Component
@ConditionalOnProperty(prefix = "app.rabbitmq", name = "enabled", havingValue = "true", matchIfMissing = true)
public class PaymentCompletedListener {

    private static final Logger log = LoggerFactory.getLogger(PaymentCompletedListener.class);

    private final OrderService orderService;
    private final ConfirmingPublisher confirmingPublisher;
    private final ObjectMapper objectMapper;
    private final MqProperties properties;
    /** Этап 9: метрики consumer'а (mq.consumer.*); null — без метрик (тесты). */
    private final ConsumerMetrics consumerMetrics;

    public PaymentCompletedListener(OrderService orderService,
                                    ConfirmingPublisher confirmingPublisher,
                                    ObjectMapper objectMapper,
                                    MqProperties properties) {
        this(orderService, confirmingPublisher, objectMapper, properties, null);
    }

    /** Этап 9: конструктор с ConsumerMetrics (инжектится из RabbitConfig). */
    public PaymentCompletedListener(OrderService orderService,
                                    ConfirmingPublisher confirmingPublisher,
                                    ObjectMapper objectMapper,
                                    MqProperties properties,
                                    ConsumerMetrics consumerMetrics) {
        this.orderService = orderService;
        this.confirmingPublisher = confirmingPublisher;
        this.objectMapper = objectMapper;
        this.properties = properties;
        this.consumerMetrics = consumerMetrics;
    }

    @RabbitListener(queues = RabbitConstants.PAYMENT_COMPLETED_QUEUE, id = RabbitConstants.PAYMENT_COMPLETED_QUEUE, ackMode = "MANUAL")
    public void onPaymentCompleted(Message message, Channel channel) throws IOException {
        // Этап 9: correlationId в MDC на всё время обработки (finally —
        // обязательно: поток listener'а переиспользуется)
        CorrelationContext.begin(CorrelationContext.fromRabbit(message));
        if (consumerMetrics != null) {
            consumerMetrics.recordReceived();
        }
        long startNanos = System.nanoTime();
        try {
            onPaymentCompletedInternal(message, channel, startNanos);
        } finally {
            CorrelationContext.end();
        }
    }

    private void onPaymentCompletedInternal(Message message, Channel channel, long startNanos)
            throws IOException {
        long deliveryTag = message.getMessageProperties().getDeliveryTag();
        int attempt = retryCount(message);

        PaymentCompletedEvent event;
        try {
            event = objectMapper.readValue(message.getBody(), PaymentCompletedEvent.class);
        } catch (Exception e) {
            // Poison message: тело не соответствует контракту, повторять бесполезно.
            log.error("POISON message in {} (deliveryTag={}, attempt={}): cannot parse JSON: {}. "
                            + "Rejecting to DLQ (basicNack requeue=false). Body preview: {}",
                    RabbitConstants.PAYMENT_COMPLETED_QUEUE, deliveryTag, attempt, e.toString(),
                    preview(message));
            channel.basicNack(deliveryTag, false, false);
            return;
        }

        log.info("Received PaymentCompleted (attempt={}): eventId={}, orderId={}, correlationId={}",
                attempt, event.eventId(), event.orderId(), event.correlationId());

        try {
            orderService.handlePaymentCompleted(event);
            log.info("Processed PaymentCompleted (basicAck): eventId={}, orderId={}, correlationId={}",
                    event.eventId(), event.orderId(), event.correlationId());
            channel.basicAck(deliveryTag, false);
            recordProcessed("success", startNanos, null);
        } catch (TransientException | DataAccessException | EventPublishException e) {
            onTransientError(channel, deliveryTag, message, event, attempt, e, startNanos);
        } catch (NonRetryableException e) {
            log.error("Non-retryable error while processing PaymentCompleted (eventId={}, orderId={}, "
                            + "correlationId={}): {}. Rejecting to DLQ immediately (basicNack requeue=false)",
                    event.eventId(), event.orderId(), event.correlationId(), e.getMessage(), e);
            channel.basicNack(deliveryTag, false, false);
            recordProcessed("error", startNanos, "non-retryable");
        } catch (Exception e) {
            // Неожиданная ошибка (NPE, баг и т.п.): повторять детерминированный сбой
            // бессмысленно — сразу в DLQ для разбора.
            log.error("UNEXPECTED error while processing PaymentCompleted (eventId={}, orderId={}, "
                    + "correlationId={}): treating as non-retryable, rejecting to DLQ",
                    event.eventId(), event.orderId(), event.correlationId(), e);
            channel.basicNack(deliveryTag, false, false);
            recordProcessed("error", startNanos, "unexpected");
        }
    }

    /** Этап 9: processing time + исход обработки (success/error). */
    private void recordProcessed(String outcome, long startNanos, String errorType) {
        if (consumerMetrics == null) {
            return;
        }
        consumerMetrics.recordProcessing("PaymentCompleted", outcome,
                java.time.Duration.ofNanos(System.nanoTime() - startNanos));
        consumerMetrics.recordProcessed(outcome);
        if (errorType != null) {
            consumerMetrics.recordError(errorType);
        }
    }

    /**
     * Transient-ошибка (или публикация не подтверждена брокером): если попытки
     * остались — в retry-очередь с backoff (оригинал при этом ack'ится, т.к.
     * «обработан» — переложен с задержкой); если исчерпаны — DLQ.
     */
    private void onTransientError(Channel channel, long deliveryTag, Message message,
                                  PaymentCompletedEvent event, int attempt, Exception e,
                                  long startNanos)
            throws IOException {
        int maxRetries = properties.getRetry().getMaxRetries();
        if (attempt < maxRetries) {
            long delayMs = properties.getRetry().backoffMillis(attempt);
            publishToRetry(message, attempt + 1, delayMs);
            log.warn("Transient error ({}), retry {}/{} in {}ms: eventId={}, orderId={}, correlationId={}",
                    e.getMessage(), attempt + 1, maxRetries, delayMs,
                    event.eventId(), event.orderId(), event.correlationId());
            channel.basicAck(deliveryTag, false);
            if (consumerMetrics != null) {
                consumerMetrics.recordRetry();
            }
        } else {
            log.error("Retries exhausted ({} retries, last error: {}): sending PaymentCompleted to DLQ. "
                            + "eventId={}, orderId={}, correlationId={}",
                    maxRetries, e.getMessage(), event.eventId(), event.orderId(), event.correlationId());
            channel.basicNack(deliveryTag, false, false);
            recordProcessed("error", startNanos, "retries-exhausted");
        }
    }

    /**
     * Публикация копии сообщения в retry-очередь: тот же body и заголовки,
     * увеличенный x-retry-count и per-message TTL (задержка доставки).
     * Когда TTL истечёт, брокер dead-letter'ит сообщение в EXCHANGE
     * (x-dead-letter-exchange retry-очереди) с ИСХОДНЫМ routing key —
     * оно вернётся в основную очередь уже с новым deliveryTag.
     */
    private void publishToRetry(Message original, int nextAttempt, long delayMs) {
        Message retryMessage = MessageBuilder.fromMessage(original)
                .setHeader(RabbitConstants.RETRY_COUNT_HEADER, nextAttempt)
                .setExpiration(String.valueOf(delayMs))
                .build();
        // Публикация retry-копии тоже с confirms: если копия не подтверждена,
        // EventPublishException уйдёт наверх и оригинал НЕ получит ack — он
        // останется in-flight, а при закрытии канала/соединения (рестарт брокера,
        // сбой сети, рестарт приложения) брокер requeue'ит unacked-сообщение,
        // и мы попробуем переложить ещё раз.
        confirmingPublisher.publish(RabbitConstants.EXCHANGE,
                RabbitConstants.PAYMENT_COMPLETED_RETRY_ROUTING_KEY, retryMessage,
                "retry(PaymentCompleted " + nextAttempt + ")");
    }

    /** Счётчик повторных попыток из заголовка (0 для первой доставки). */
    static int retryCount(Message message) {
        Object value = message.getMessageProperties()
                .getHeader(RabbitConstants.RETRY_COUNT_HEADER);
        return value instanceof Number n ? n.intValue() : 0;
    }

    private static String preview(Message message) {
        String body = new String(message.getBody());
        return body.length() > 200 ? body.substring(0, 200) + "..." : body;
    }
}
