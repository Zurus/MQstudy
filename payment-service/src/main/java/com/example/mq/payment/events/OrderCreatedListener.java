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
import java.time.Duration;

/**
 * Consumer payment-service: слушает OrderCreated (этап 3: ack + retry + DLQ).
 *
 * <p><b>RabbitMQ-режим</b> (этапы 3-4): активен при {@code app.rabbitmq.enabled=true}
 * (дефолт). При {@code app.rabbitmq.enabled=false} (профиль "kafka", этап 5)
 * этот слушатель не создаётся, платёжный поток идёт через Kafka
 * (KafkaOrderCreatedListener).
 *
 * <p>Manual acknowledgement: {@code basicAck} — ТОЛЬКО после успешной обработки
 * (платёж записан в БД, PaymentCompleted опубликован И подтверждён брокером).
 *
 * <p>Таблица обработки ошибок:
 * <ul>
 *   <li>успех → {@code basicAck};</li>
 *   <li>{@link TransientException} (шлюз временно недоступен),
 *       {@link DataAccessException} (Spring-обёртка ошибок БД) или
 *       {@link EventPublishException} (PaymentCompleted не подтверждён брокером)
 *       и попытки остались → копия сообщения в retry-очередь с per-message TTL
 *       (exponential backoff), оригинал ack'ится; после TTL брокер вернёт
 *       сообщение в основную очередь;</li>
 *   <li>то же самое, но попытки исчерпаны → {@code basicNack(requeue=false)} → DLX → DLQ;</li>
 *   <li>{@link NonRetryableException} (шлюз отклонил платёж — повтор бессмыслен)
 *       или poison-сообщение (тело не читается) → сразу DLQ;</li>
 *   <li>любое другое исключение (неожиданный баг) → DLQ с пометкой
 *       «неожиданная ошибка» (повторять детерминированный баг бессмысленно).</li>
 * </ul>
 *
 * <p>Сообщение принимается сырым ({@link Message}): разбор JSON делаем сами,
 * чтобы «битое» сообщение ловилось здесь и уходило в DLQ с понятным логом.
 *
 * <p>Этап 9: correlationId из AMQP-заголовка (fallback — поле JSON) попадает
 * в MDC на время обработки (логи несут [cid:...]); метрики received/
 * processed (success/duplicate/retried/error) через ConsumerMetrics.
 */
@Component
@ConditionalOnProperty(prefix = "app.rabbitmq", name = "enabled", havingValue = "true", matchIfMissing = true)
public class OrderCreatedListener {

    private static final Logger log = LoggerFactory.getLogger(OrderCreatedListener.class);

    private final PaymentService paymentService;
    private final ConfirmingPublisher confirmingPublisher;
    private final PaymentEventPublisher paymentEvents;
    private final ObjectMapper objectMapper;
    private final MqProperties properties;
    /**
     * Этап 8E: метрики производительности (processing time, error/retry rate).
     * Может быть null (старый конструктор/тесты) — finish() учитывает.
     */
    private final ConsumerMetrics consumerMetrics;

    /**
     * Этап 8E: конструктор с метриками. Spring выбирает его автоматически
     * (ConsumerMetrics — бён RabbitConfig в RabbitMQ-режиме).
     */
    public OrderCreatedListener(PaymentService paymentService,
                                ConfirmingPublisher confirmingPublisher,
                                PaymentEventPublisher paymentEvents,
                                ObjectMapper objectMapper,
                                MqProperties properties,
                                ConsumerMetrics consumerMetrics) {
        this.paymentService = paymentService;
        this.confirmingPublisher = confirmingPublisher;
        this.paymentEvents = paymentEvents;
        this.objectMapper = objectMapper;
        this.properties = properties;
        this.consumerMetrics = consumerMetrics;
    }

    public OrderCreatedListener(PaymentService paymentService,
                                ConfirmingPublisher confirmingPublisher,
                                PaymentEventPublisher paymentEvents,
                                ObjectMapper objectMapper,
                                MqProperties properties) {
        this(paymentService, confirmingPublisher, paymentEvents, objectMapper,
                properties, null);
    }

    @RabbitListener(queues = RabbitConstants.ORDER_CREATED_QUEUE, id = RabbitConstants.ORDER_CREATED_QUEUE, ackMode = "MANUAL")
    public void onOrderCreated(Message message, Channel channel) throws IOException {
        // Этап 9: correlationId в MDC на всё время обработки (finally —
        // обязательно: поток listener'а переиспользуется)
        CorrelationContext.begin(CorrelationContext.fromRabbit(message));
        if (consumerMetrics != null) {
            consumerMetrics.recordReceived();
        }
        try {
            onOrderCreatedInternal(message, channel);
        } finally {
            CorrelationContext.end();
        }
    }

    private void onOrderCreatedInternal(Message message, Channel channel) throws IOException {
        long startNanos = System.nanoTime();
        long deliveryTag = message.getMessageProperties().getDeliveryTag();
        int attempt = retryCount(message);

        OrderCreatedEvent event;
        try {
            event = objectMapper.readValue(message.getBody(), OrderCreatedEvent.class);
        } catch (Exception e) {
            // Poison message: тело не соответствует контракту, повторять бесполезно.
            log.error("POISON message in {} (deliveryTag={}, attempt={}): cannot parse JSON: {}. "
                            + "Rejecting to DLQ (basicNack requeue=false). Body preview: {}",
                    RabbitConstants.ORDER_CREATED_QUEUE, deliveryTag, attempt, e.toString(),
                    preview(message));
            finish("OrderCreated", startNanos, "error", "poison");
            channel.basicNack(deliveryTag, false, false);
            return;
        }

        log.info("Received OrderCreated (attempt={}): eventId={}, orderId={}, correlationId={}",
                attempt, event.eventId(), event.orderId(), event.correlationId());

        try {
            // этап 5: обработка и публикация разделены — listener решает транспорт
            Payment completed = paymentService.processOrderCreated(event);
            if (completed != null) {
                paymentEvents.publishPaymentCompleted(PaymentCompletedEvent.forPayment(
                        completed.getId(), completed.getOrderId(), completed.getAmount(),
                        event.correlationId()));
                log.info("Processed OrderCreated (basicAck): eventId={}, orderId={}, correlationId={}",
                        event.eventId(), event.orderId(), event.correlationId());
            } else {
                // Этап 9: идемпотентный дубликат (marker processed_events) —
                // business-эффект уже применён, повторно платёж не создаём
                log.info("DUPLICATE OrderCreated (idempotently skipped, basicAck): eventId={}, "
                        + "orderId={}, correlationId={}",
                        event.eventId(), event.orderId(), event.correlationId());
            }
            channel.basicAck(deliveryTag, false);
            if (completed != null) {
                finish("OrderCreated", startNanos, "success", null);
            } else if (consumerMetrics != null) {
                // дубликат — не ошибка и не «свежая» обработка: свой исход
                consumerMetrics.recordProcessing("OrderCreated", "success",
                        Duration.ofNanos(System.nanoTime() - startNanos));
                consumerMetrics.recordProcessed("duplicate");
            }
        } catch (TransientException | DataAccessException | EventPublishException e) {
            onTransientError(channel, deliveryTag, message, event, attempt, e, startNanos);
        } catch (NonRetryableException e) {
            log.error("Non-retryable error while processing OrderCreated (eventId={}, orderId={}, "
                            + "correlationId={}): {}. Rejecting to DLQ immediately (basicNack requeue=false)",
                    event.eventId(), event.orderId(), event.correlationId(), e.getMessage(), e);
            finish("OrderCreated", startNanos, "error", "non_retryable");
            channel.basicNack(deliveryTag, false, false);
        } catch (Exception e) {
            // Неожиданная ошибка (NPE, баг и т.п.): повторять детерминированный сбой
            // бессмысленно — сразу в DLQ для разбора.
            log.error("UNEXPECTED error while processing OrderCreated (eventId={}, orderId={}, "
                    + "correlationId={}): treating as non-retryable, rejecting to DLQ",
                    event.eventId(), event.orderId(), event.correlationId(), e);
            finish("OrderCreated", startNanos, "error", "unexpected");
            channel.basicNack(deliveryTag, false, false);
        }
    }

    /**
     * Этап 8E: фиксация времени обработки сообщения (от входа до ack/nack)
     * и, при ошибке, счётчика ошибок (тип — причина).
     */
    private void finish(String name, long startNanos, String result, String errorType) {
        if (consumerMetrics == null) {
            return;
        }
        consumerMetrics.recordProcessing(name, result,
                Duration.ofNanos(System.nanoTime() - startNanos));
        // Этап 9: исход обработки (success/error) — отдельный счётчик
        consumerMetrics.recordProcessed(result);
        if (errorType != null) {
            consumerMetrics.recordError(errorType);
        }
    }

    /**
     * Transient-ошибка (или подтверждение публикации не получено): если попытки
     * остались — в retry-очередь с backoff (оригинал ack'ится — он «обработан»:
     * переложен с задержкой); если исчерпаны — DLQ.
     */
    private void onTransientError(Channel channel, long deliveryTag, Message message,
                                  OrderCreatedEvent event, int attempt, Exception e, long startNanos)
            throws IOException {
        int maxRetries = properties.getRetry().getMaxRetries();
        if (attempt < maxRetries) {
            long delayMs = properties.getRetry().backoffMillis(attempt);
            publishToRetry(message, attempt + 1, delayMs);
            // Этап 8E: повторная доставка — в метрику retry rate
            if (consumerMetrics != null) {
                consumerMetrics.recordRetry();
            }
            log.warn("Transient error ({}), retry {}/{} in {}ms: eventId={}, orderId={}, correlationId={}",
                    e.getMessage(), attempt + 1, maxRetries, delayMs,
                    event.eventId(), event.orderId(), event.correlationId());
            channel.basicAck(deliveryTag, false);
            // сообщение «переложено с задержкой» — для текущего обработчика
            // это нормальный исход (retry), а не ошибка
            if (consumerMetrics != null) {
                // processing time — как успех (без DLQ); исход — отдельный
                consumerMetrics.recordProcessing("OrderCreated", "success",
                        Duration.ofNanos(System.nanoTime() - startNanos));
                consumerMetrics.recordProcessed("retried");
            }
        } else {
            log.error("Retries exhausted ({} retries, last error: {}): sending OrderCreated to DLQ. "
                            + "eventId={}, orderId={}, correlationId={}",
                    maxRetries, e.getMessage(), event.eventId(), event.orderId(), event.correlationId());
            finish("OrderCreated", startNanos, "error", "retry_exhausted");
            channel.basicNack(deliveryTag, false, false);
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
                RabbitConstants.ORDER_CREATED_RETRY_ROUTING_KEY, retryMessage,
                "retry(OrderCreated " + nextAttempt + ")");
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
