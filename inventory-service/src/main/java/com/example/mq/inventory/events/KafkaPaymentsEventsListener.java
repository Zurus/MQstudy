package com.example.mq.inventory.events;

import com.example.mq.common.KafkaConstants;
import com.example.mq.common.MqProperties;
import com.example.mq.common.PaymentCompletedEvent;
import com.example.mq.common.errors.EventPublishException;
import com.example.mq.common.errors.NonRetryableException;
import com.example.mq.common.errors.TransientException;
import com.example.mq.inventory.service.InventoryService;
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
 * Consumer inventory-service (этап 8, saga): слушает topic
 * {@code payments.events} (consumer group {@code inventory-group}).
 *
 * <p>«Полиглотный» топик: тип события — заголовок {@code x-event-type},
 * который ставит payment-service. Для inventory-service важен:
 * <ul>
 *   <li>{@code PaymentCompleted} — «платёж удержан, резервируй товар»:
 *       резерв конкретного товара/количества + публикация
 *       InventoryReserved (остатка хватило) или InventoryFailed
 *       (нет остатка/товара) в topic {@code inventory.events} (key =
 *       orderId). Всё — в одной транзакции (см. InventoryService);</li>
 *   <li>остальные типы (PaymentRefunded) — не для inventory-service:
 *       log + ack.</li>
 * </ul>
 *
 * <p>Manual offset: ack ТОЛЬКО после успешной обработки (запись резерва в
 * БД + событие подтверждено Kafka). Crash до ack — redelivery
 * (at-least-once), идемпотентность по orderId гасит дубли (запись
 * reservations уже есть — no-op).
 *
 * <p>Обработка ошибок (bounded retry, НЕ бесконечный):
 * <ul>
 *   <li>успех (вкл. «нет на складе» — это бизнес-результат, а не сбой:
 *       InventoryFailed опубликован) → {@code acknowledge()};</li>
 *   <li>{@link TransientException}, {@link DataAccessException} (БД, вкл.
 *       OptimisticLockException от @Version при параллельной гонке за
 *       остаток) или {@link EventPublishException} (брокер не подтвердил
 *       InventoryReserved/InventoryFailed) → повтор в памяти с backoff
 *       (app.mq.retry);</li>
 *   <li>retry исчерпаны (максимум app.mq.retry.max-retries) → DLT
 *       {@code payments.events.dlt}, ack — конечная точка, бесконечного
 *       retry нет;</li>
 *   <li>{@link NonRetryableException} или poison (нечитаемый JSON) →
 *       сразу DLT, ack.</li>
 * </ul>
 */
@Component
@ConditionalOnProperty(prefix = "app.kafka", name = "enabled", havingValue = "true")
public class KafkaPaymentsEventsListener {

    private static final Logger log = LoggerFactory.getLogger(KafkaPaymentsEventsListener.class);

    private final InventoryService inventoryService;
    private final KafkaTemplate<String, String> kafka;
    private final ObjectMapper objectMapper;
    private final MqProperties properties;

    public KafkaPaymentsEventsListener(InventoryService inventoryService,
                                       KafkaTemplate<String, String> kafka,
                                       ObjectMapper objectMapper,
                                       MqProperties properties) {
        this.inventoryService = inventoryService;
        this.kafka = kafka;
        this.objectMapper = objectMapper;
        this.properties = properties;
    }

    @KafkaListener(topics = KafkaConstants.PAYMENTS_EVENTS_TOPIC,
            groupId = KafkaConstants.INVENTORY_CONSUMER_GROUP,
            containerFactory = "kafkaListenerContainerFactory")
    public void onPaymentsEvents(ConsumerRecord<String, String> record, Acknowledgment ack) {
        String type = header(record, KafkaConstants.EVENT_TYPE_HEADER);
        switch (type) {
            case KafkaConstants.EVENT_PAYMENT_COMPLETED -> process(record, ack,
                    "PaymentCompleted",
                    json -> objectMapper.readValue(json, PaymentCompletedEvent.class),
                    event -> {
                        // резерв + маркер eventId + публикация
                        // InventoryReserved/InventoryFailed — в одной
                        // транзакции (InventoryService, этап 8B)
                        inventoryService.processPaymentCompleted(
                                event.eventId(), event.orderId(), event.productId(),
                                event.quantity(), event.correlationId());
                        log.info("Reserved stock for PaymentCompleted (offset committed): "
                                + "eventId={}, orderId={}, product={}, qty={}, correlationId={}",
                                event.eventId(), event.orderId(), event.productId(),
                                event.quantity(), event.correlationId());
                    });
            default -> {
                // PaymentRefunded — для order-service (завершение компенсации),
                // inventory-service не нужен
                log.warn("Event of type '{}' in {} (key={}, offset={}) is not for "
                                + "inventory-service — skipping (ack).",
                        type, record.topic(), record.key(), record.offset());
                ack.acknowledge();
            }
        }
    }

    /**
     * Обработка одного события: parse -> (bounded) retry -> ack / DLT.
     * Bounded: максимум app.mq.retry.max-retries попыток; дальше DLT.
     */
    private <E> void process(ConsumerRecord<String, String> record, Acknowledgment ack,
                             String name, Parser<E> parser, Consumer<E> handler) {
        E event;
        try {
            event = parser.parse(record.value());
        } catch (Exception e) {
            // Poison: тело не соответствует контракту — повторять бесполезно
            log.error("POISON record in {} (key={}, offset={}): cannot parse JSON: {}. "
                            + "Sending to DLT {} (value preview: {})",
                    record.topic(), record.key(), record.offset(),
                    e.toString(), KafkaConstants.PAYMENTS_EVENTS_DLT, preview(record.value()));
            if (publishToDlt(record, "poison: " + e.getMessage())) {
                ack.acknowledge();
            }
            return;
        }

        log.info("Received {} from Kafka (key={}, offset={}): {}",
                name, record.key(), record.offset(), shortDesc(event));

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
                log.error("Retries exhausted ({} retries, last error: {}): sending {} "
                                + "to DLT {}. {}",
                        maxRetries, e.getMessage(), name,
                        KafkaConstants.PAYMENTS_EVENTS_DLT, shortDesc(event));
                if (publishToDlt(record, "transient-retries-exhausted: " + e.getMessage())) {
                    ack.acknowledge();
                }
                return;
            } catch (NonRetryableException e) {
                log.error("Non-retryable error while processing {} ({}): {}. Sending to DLT {} "
                                + "immediately",
          
                        name, shortDesc(event), e.getMessage(),
                        KafkaConstants.PAYMENTS_EVENTS_DLT);
                if (publishToDlt(record, "non-retryable: " + e.getMessage())) {
                    ack.acknowledge();
                }
                return;
            } catch (Exception e) {
                // Неожиданная ошибка (NPE, баг и т.п.) — сразу DLT
                log.error("UNEXPECTED error while processing {} ({}): treating as "
                                + "non-retryable, sending to DLT {}",
                        name, shortDesc(event),
                        KafkaConstants.PAYMENTS_EVENTS_DLT, e);
                if (publishToDlt(record, "unexpected: " + e.getMessage())) {
                    ack.acknowledge();
                }
                return;
            }
        }
    }

    /**
     * Запись в dead-letter topic: тот же key (orderId) и value (исходный JSON),
     * плюс заголовки с источником и причиной. СИНХРОННО (acks=all).
     *
     * @return true, если DLT-запись подтверждена (можно ack оригинала);
     *         false — оригинал НЕ ack'им, брокер доставит его ещё раз
     */
    private boolean publishToDlt(ConsumerRecord<String, String> record, String reason) {
        try {
            ProducerRecord<String, String> dl = new ProducerRecord<>(
                    KafkaConstants.PAYMENTS_EVENTS_DLT, record.key(), record.value());
            dl.headers().add(KafkaConstants.DL_SOURCE_TOPIC_HEADER,
                    record.topic().getBytes(StandardCharsets.UTF_8));
            dl.headers().add(KafkaConstants.DL_REASON_HEADER,
                    reason.getBytes(StandardCharsets.UTF_8));
            kafka.send(dl).get(properties.getConfirmTimeout().toMillis(), TimeUnit.MILLISECONDS);
            return true;
        } catch (Exception e) {
            log.error("Failed to publish to DLT {} (key={}, reason={}): {}. "
                            + "Original record will be redelivered (no ack)",
                    KafkaConstants.PAYMENTS_EVENTS_DLT, record.key(), reason, e.getMessage());
            return false;
        }
    }

    private static String header(ConsumerRecord<String, String> record, String name) {
        org.apache.kafka.common.header.Header h = record.headers().lastHeader(name);
        return h == null ? "" : new String(h.value(), StandardCharsets.UTF_8);
    }

    private static String shortDesc(Object event) {
        if (event instanceof PaymentCompletedEvent e) {
            return "eventId=" + e.eventId() + ", orderId=" + e.orderId()
                    + ", product=" + e.productId() + ", qty=" + e.quantity();
        }
        return String.valueOf(event);
    }

    /** Парсер JSON: checked-исключение (JsonProcessingException) — в DLT как poison. */
    @FunctionalInterface
    private interface Parser<E> {
        E parse(String json) throws Exception;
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
