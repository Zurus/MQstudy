package com.example.mq.order.events;

import com.example.mq.common.InventoryFailedEvent;
import com.example.mq.common.InventoryReservedEvent;
import com.example.mq.common.KafkaConstants;
import com.example.mq.common.MqProperties;
import com.example.mq.common.errors.EventPublishException;
import com.example.mq.common.errors.NonRetryableException;
import com.example.mq.common.errors.TransientException;
import com.example.mq.order.service.OrderService;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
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
import java.util.function.Consumer;

/**
 * Этап 8 (saga): consumer order-service для topic {@code inventory.events}
 * (consumer group {@code orders-inventory-group}).
 *
 * <p>Тип события — заголовок {@code x-event-type} (его ставит
 * inventory-service):
 * <ul>
 *   <li>{@code InventoryReserved} — PAID -> CONFIRMED: успешный сценарий
 *       завершён (оплата + резерв товара);</li>
 *   <li>{@code InventoryFailed} — ИНИЦИАЦИЯ компенсации:
 *       PAID -> CANCELLING + OrderCancelled (вернуть платёж) либо
 *       CREATED -> FAILED (сбой до оплаты, возвращать нечего).</li>
 * </ul>
 *
 * <p>Идемпотентность: каждый eventId обрабатывается ОДИН раз
 * (маркер processed_saga_events в той же транзакции, что и смена статуса —
 * см. OrderService). Повтор InventoryFailed НЕ запускает вторую
 * компенсацию.
 *
 * <p>Manual offset + bounded retry + DLT {@code inventory.events.dlt} —
 * та же механика, что в {@link KafkaPaymentsEventsListener}.
 */
@Component
@ConditionalOnProperty(prefix = "app.kafka", name = "enabled", havingValue = "true")
public class KafkaInventoryEventsListener {

    private static final Logger log = LoggerFactory.getLogger(KafkaInventoryEventsListener.class);

    private final OrderService orderService;
    private final KafkaTemplate<String, String> kafka;
    private final ObjectMapper objectMapper;
    private final MqProperties properties;

    public KafkaInventoryEventsListener(OrderService orderService,
                                        KafkaTemplate<String, String> kafka,
                                        ObjectMapper objectMapper,
                                        MqProperties properties) {
        this.orderService = orderService;
        this.kafka = kafka;
        this.objectMapper = objectMapper;
        this.properties = properties;
    }

    @KafkaListener(topics = KafkaConstants.INVENTORY_EVENTS_TOPIC,
            groupId = KafkaConstants.ORDERS_INVENTORY_CONSUMER_GROUP,
            containerFactory = "kafkaListenerContainerFactory")
    public void onInventoryEvents(ConsumerRecord<String, String> record, Acknowledgment ack) {
        String type = header(record, KafkaConstants.EVENT_TYPE_HEADER);
        switch (type) {
            case KafkaConstants.EVENT_INVENTORY_RESERVED -> process(record, ack,
                    "InventoryReserved",
                    json -> objectMapper.readValue(json, InventoryReservedEvent.class),
                    event -> {
                        orderService.handleInventoryReserved(event);
                        log.info("InventoryReserved handled (offset committed): orderId={}, "
                                + "correlationId={}", event.orderId(), event.correlationId());
                    });
            case KafkaConstants.EVENT_INVENTORY_FAILED -> process(record, ack,
                    "InventoryFailed",
                    json -> objectMapper.readValue(json, InventoryFailedEvent.class),
                    event -> {
                        orderService.handleInventoryFailed(event);
                        log.info("InventoryFailed handled (offset committed): orderId={}, "
                                + "reason={}, correlationId={}",
                                event.orderId(), event.reason(), event.correlationId());
                    });
            default -> {
                log.warn("Event of unknown type '{}' in {} (key={}, offset={}) is not for "
                                + "order-service — skipping (ack).",
                        type, record.topic(), record.key(), record.offset());
                ack.acknowledge();
            }
        }
    }

    /** Обработка: parse -> (bounded) retry -> ack / DLT. См. README «Этап 8». */
    private <E> void process(ConsumerRecord<String, String> record, Acknowledgment ack,
                             String name, Parser<E> parser,
                             Consumer<E> handler) {
        E event;
        try {
            event = parser.parse(record.value());
        } catch (Exception e) {
            log.error("POISON/unreadable record in {} (key={}, offset={}): {}. "
                            + "Sending to DLT {}. Body preview: {}",
                    record.topic(), record.key(), record.offset(), e.toString(),
                    KafkaConstants.INVENTORY_EVENTS_DLT, preview(record.value()));
            if (publishToDlt(record, "poison: " + e.getMessage())) {
                ack.acknowledge();
            }
            return;
        }

        log.info("Received {} from Kafka (key={}, offset={}): orderId={}, correlationId={}",
                name, record.key(), record.offset(),
                orderIdOf(event), correlationOf(event));

        int maxRetries = properties.getRetry().getMaxRetries();
        for (int attempt = 0; ; attempt++) {
            try {
                handler.accept(event);
                ack.acknowledge();
                return;
            } catch (TransientException | DataAccessException | EventPublishException e) {
                if (attempt < maxRetries) {
                    long delayMs = properties.getRetry().backoffMillis(attempt);
                    log.warn("Transient error ({}), in-memory retry {}/{} in {}ms: {}",
                            e.getMessage(), attempt + 1, maxRetries, delayMs, shortDesc(event));
                    sleep(delayMs);
                    continue;
                }
                log.error("Retries exhausted ({} retries, last: {}): sending {} to DLT {}. {}",
                        maxRetries, e.getMessage(), name,
                        KafkaConstants.INVENTORY_EVENTS_DLT, shortDesc(event));
                if (publishToDlt(record, "transient-retries-exhausted: " + e.getMessage())) {
                    ack.acknowledge();
                }
                return;
            } catch (NonRetryableException e) {
                log.error("Non-retryable error ({}): sending {} to DLT {}. {}",
                        e.getMessage(), name, KafkaConstants.INVENTORY_EVENTS_DLT,
                        shortDesc(event));
                if (publishToDlt(record, "non-retryable: " + e.getMessage())) {
                    ack.acknowledge();
                }
                return;
            } catch (Exception e) {
                log.error("UNEXPECTED error while handling {} ({}): sending to DLT {}",
                        name, shortDesc(event), KafkaConstants.INVENTORY_EVENTS_DLT, e);
                if (publishToDlt(record, "unexpected: " + e.getMessage())) {
                    ack.acknowledge();
                }
                return;
            }
        }
    }

    /** Запись в DLT (тот же key и value + заголовки причины). */
    private boolean publishToDlt(ConsumerRecord<String, String> record, String reason) {
        try {
            ProducerRecord<String, String> dl = new ProducerRecord<>(
                    KafkaConstants.INVENTORY_EVENTS_DLT, record.key(), record.value());
            dl.headers().add(KafkaConstants.DL_SOURCE_TOPIC_HEADER,
                    record.topic().getBytes(StandardCharsets.UTF_8));
            dl.headers().add(KafkaConstants.DL_REASON_HEADER,
                    reason.getBytes(StandardCharsets.UTF_8));
            kafka.send(dl).get(properties.getConfirmTimeout().toMillis(), TimeUnit.MILLISECONDS);
            return true;
        } catch (Exception e) {
            log.error("Failed to publish to DLT {} (key={}, reason={}): {}. "
                            + "Original record will be redelivered (no ack)",
                    KafkaConstants.INVENTORY_EVENTS_DLT, record.key(), reason, e.getMessage());
            return false;
        }
    }

    private static String header(ConsumerRecord<String, String> record, String name) {
        org.apache.kafka.common.header.Header h = record.headers().lastHeader(name);
        return h == null ? "" : new String(h.value(), StandardCharsets.UTF_8);
    }

    /** Парсер JSON: checked-исключение (JsonProcessingException) — в DLT как poison. */
    @FunctionalInterface
    private interface Parser<E> {
        E parse(String json) throws Exception;
    }

    private static java.util.UUID orderIdOf(Object event) {
        if (event instanceof InventoryReservedEvent e) return e.orderId();
        if (event instanceof InventoryFailedEvent e) return e.orderId();
        return null;
    }

    private static String correlationOf(Object event) {
        if (event instanceof InventoryReservedEvent e) return e.correlationId();
        if (event instanceof InventoryFailedEvent e) return e.correlationId();
        return null;
    }

    private static String shortDesc(Object event) {
        if (event instanceof InventoryReservedEvent e) {
            return "orderId=" + e.orderId() + ", product=" + e.productId();
        }
        if (event instanceof InventoryFailedEvent e) {
            return "orderId=" + e.orderId() + ", reason=" + e.reason();
        }
        return String.valueOf(event);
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
