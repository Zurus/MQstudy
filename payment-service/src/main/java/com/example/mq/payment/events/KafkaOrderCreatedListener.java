package com.example.mq.payment.events;

import com.example.mq.common.KafkaConstants;
import com.example.mq.common.MqProperties;
import com.example.mq.common.OrderCreatedEvent;
import com.example.mq.common.PaymentCompletedEvent;
import com.example.mq.common.errors.EventPublishException;
import com.example.mq.common.errors.NonRetryableException;
import com.example.mq.common.errors.TransientException;
import com.example.mq.payment.domain.Payment;
import com.example.mq.payment.service.PaymentService;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.dao.DataAccessException;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.TimeUnit;

/**
 * Consumer payment-service (этап 5, Kafka-путь): слушает OrderCreated
 * из topic {@code orders.events} (consumer group {@code payments-group}).
 *
 * <p>Manual offset management: {@code enable.auto.commit=false} +
 * {@link Acknowledgment#acknowledge()} — offset коммитится ТОЛЬКО после
 * успешной обработки (платёж в БД + PaymentCompleted опубликован И
 * подтверждён Kafka). Если consumer упадёт ДО ack — брокер доставит
 * сообщение ещё раз (at-least-once), идемпотентность обработки
 * (по orderId) гарантирует отсутствие дублей.
 *
 * <p>Обработка ошибок (аналог таблицы этапа 3, адаптирован под Kafka —
 * в Kafka нет retry-очередей с TTL, повтор — в памяти listener'а):
 * <ul>
 *   <li>успех → {@code acknowledge()};</li>
 *   <li>{@link TransientException} (шлюз временно недоступен),
 *       {@link DataAccessException} (БД) или {@link EventPublishException}
 *       (PaymentCompleted не подтверждён Kafka) → повтор в памяти с
 *       exponential backoff (1s, 2s, 4s — app.mq.retry);</li>
 *   <li>retry исчерпаны → сообщение в DLT {@code orders.events.dlt}, ack;</li>
 *   <li>{@link NonRetryableException} (шлюз отклонил) или poison-сообщение
 *       (тело не читается) → сразу DLT, ack;</li>
 *   <li>неожиданное исключение → DLT, ack (повторять детерминированный баг
 *       бессмысленно);</li>
 *   <li>если сама запись в DLT не подтверждена → НЕ ack: брокер redeliver-нет
 *       сообщение, и мы попробуем отправить в DLT ещё раз.</li>
 * </ul>
 *
 * <p>Учебное замечание: в-memory retry БЛОКИРУЕТ партицию на время backoff
 * (другие сообщения этой партиции ждут). Это осознанное упрощение: для
 * продакшена — retry-topic или backpressure (см. README «Этап 5»).
 */
@Component
@ConditionalOnProperty(prefix = "app.kafka", name = "enabled", havingValue = "true")
public class KafkaOrderCreatedListener {

    private static final Logger log = LoggerFactory.getLogger(KafkaOrderCreatedListener.class);

    private final PaymentService paymentService;
    private final KafkaPaymentEventPublisher kafkaPaymentEvents;
    private final KafkaTemplate<String, String> kafka;
    private final ObjectMapper objectMapper;
    private final MqProperties properties;

    public KafkaOrderCreatedListener(PaymentService paymentService,
                                     KafkaPaymentEventPublisher kafkaPaymentEvents,
                                     KafkaTemplate<String, String> kafka,
                                     ObjectMapper objectMapper,
                                     MqProperties properties) {
        this.paymentService = paymentService;
        this.kafkaPaymentEvents = kafkaPaymentEvents;
        this.kafka = kafka;
        this.objectMapper = objectMapper;
        this.properties = properties;
    }

    @KafkaListener(topics = KafkaConstants.ORDERS_EVENTS_TOPIC,
            groupId = KafkaConstants.PAYMENTS_CONSUMER_GROUP,
            containerFactory = "kafkaListenerContainerFactory")
    public void onOrderCreated(ConsumerRecord<String, String> record, Acknowledgment ack) {
        OrderCreatedEvent event;
        try {
            event = objectMapper.readValue(record.value(), OrderCreatedEvent.class);
        } catch (Exception e) {
            // Poison: тело не соответствует контракту — повторять бесполезно
            log.error("POISON record in {} (key={}, offset={}): cannot parse JSON: {}. "
                            + "Sending to DLT {} (value preview: {})",
                    KafkaConstants.ORDERS_EVENTS_TOPIC, record.key(), record.offset(),
                    e.toString(), KafkaConstants.ORDERS_EVENTS_DLT, preview(record.value()));
            if (publishToDlt(record, "poison: " + e.getMessage())) {
                ack.acknowledge();
            }
            return;
        }

        log.info("Received OrderCreated from Kafka (key={}, offset={}): eventId={}, "
                        + "orderId={}, correlationId={}",
                record.key(), record.offset(), event.eventId(), event.orderId(), event.correlationId());

        int maxRetries = properties.getRetry().getMaxRetries();
        for (int attempt = 0; ; attempt++) {
            try {
                Payment completed = paymentService.processOrderCreated(event);
                if (completed != null) {
                    kafkaPaymentEvents.publishPaymentCompleted(PaymentCompletedEvent.forPayment(
                            completed.getId(), completed.getOrderId(), completed.getAmount(),
                            event.correlationId()));
                }
                log.info("Processed OrderCreated (offset committed): eventId={}, orderId={}, "
                                + "correlationId={}",
                        event.eventId(), event.orderId(), event.correlationId());
                ack.acknowledge();
                return;
            } catch (TransientException | DataAccessException | EventPublishException e) {
                if (attempt < maxRetries) {
                    long delayMs = properties.getRetry().backoffMillis(attempt);
                    log.warn("Transient error ({}), in-memory retry {}/{} in {}ms: "
                                    + "eventId={}, orderId={}, correlationId={}",
                            e.getMessage(), attempt + 1, maxRetries, delayMs,
                            event.eventId(), event.orderId(), event.correlationId());
                    sleep(delayMs);
                    continue;
                }
                log.error("Retries exhausted ({} retries, last error: {}): sending OrderCreated "
                                + "to DLT {}. eventId={}, orderId={}, correlationId={}",
                        maxRetries, e.getMessage(), KafkaConstants.ORDERS_EVENTS_DLT,
                        event.eventId(), event.orderId(), event.correlationId());
                if (publishToDlt(record, "transient-retries-exhausted: " + e.getMessage())) {
                    ack.acknowledge();
                }
                return;
            } catch (NonRetryableException e) {
                log.error("Non-retryable error while processing OrderCreated (eventId={}, orderId={}, "
                                + "correlationId={}): {}. Sending to DLT {} immediately",
                        event.eventId(), event.orderId(), event.correlationId(),
                        e.getMessage(), KafkaConstants.ORDERS_EVENTS_DLT);
                if (publishToDlt(record, "non-retryable: " + e.getMessage())) {
                    ack.acknowledge();
                }
                return;
            } catch (Exception e) {
                // Неожиданная ошибка (NPE, баг и т.п.) — сразу DLT
                log.error("UNEXPECTED error while processing OrderCreated (eventId={}, orderId={}, "
                                + "correlationId={}): treating as non-retryable, sending to DLT {}",
                        event.eventId(), event.orderId(), event.correlationId(),
                        KafkaConstants.ORDERS_EVENTS_DLT, e);
                if (publishToDlt(record, "unexpected: " + e.getMessage())) {
                    ack.acknowledge();
                }
                return;
            }
        }
    }

    /**
     * Запись в dead-letter topic: тот же key (orderId) и value (исходный JSON),
     * плюс заголовки с источником и причиной. СИНХРОННО: ждём подтверждения
     * брокера (acks=all).
     *
     * @return true, если DLT-запись подтверждена (можно ack оригинала);
     *         false — оригинал НЕ ack'им, брокер доставит его ещё раз
     */
    private boolean publishToDlt(ConsumerRecord<String, String> record, String reason) {
        try {
            org.apache.kafka.clients.producer.ProducerRecord<String, String> dl =
                    new org.apache.kafka.clients.producer.ProducerRecord<>(
                            KafkaConstants.ORDERS_EVENTS_DLT, record.key(), record.value());
            dl.headers().add(KafkaConstants.DL_SOURCE_TOPIC_HEADER,
                    record.topic().getBytes(StandardCharsets.UTF_8));
            dl.headers().add(KafkaConstants.DL_REASON_HEADER,
                    reason.getBytes(StandardCharsets.UTF_8));
            kafka.send(dl).get(properties.getConfirmTimeout().toMillis(), TimeUnit.MILLISECONDS);
            return true;
        } catch (Exception e) {
            log.error("Failed to publish to DLT {} (key={}, reason={}): {}. "
                            + "Original record will be redelivered (no ack)",
                    KafkaConstants.ORDERS_EVENTS_DLT, record.key(), reason, e.getMessage());
            return false;
        }
    }

    private static void sleep(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static String preview(String value) {
        return value.length() > 200 ? value.substring(0, 200) + "..." : value;
    }
}
