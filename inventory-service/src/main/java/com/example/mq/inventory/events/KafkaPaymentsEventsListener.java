package com.example.mq.inventory.events;

import com.example.mq.common.KafkaConstants;
import com.example.mq.common.PaymentCompletedEvent;
import com.example.mq.common.dlq.EventValidation;
import com.example.mq.common.dlq.KafkaConsumerPipeline;
import com.example.mq.inventory.service.InventoryService;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;

/**
 * Consumer inventory-service (этап 8, расширено 8C): слушает topic
 * {@code payments.events} (consumer group {@code inventory-group}).
 *
 * <p>Тип события — заголовок {@code x-event-type}:
 * <ul>
 *   <li>{@code PaymentCompleted} — «платёж удержан, резервируй товар»:
 *       резерв конкретного товара/количества + публикация
 *       InventoryReserved (остатка хватило) или InventoryFailed
 *       (нет остатка/товара) в topic {@code inventory.events} (key =
 *       orderId). Всё — в одной транзакции (InventoryService, этап 8B);</li>
 *   <li>PaymentRefunded — не для inventory-service: skip+ack.</li>
 * </ul>
 *
 * <p>Manual offset: ack ТОЛЬКО после успешной обработки (запись резерва в
 * БД + событие подтверждено Kafka). Crash до ack — redelivery (at-least-
 * once), идемпотентность по eventId/orderId гасит дубли (этап 8B).
 *
 * <p>Механика ошибки — общий {@link KafkaConsumerPipeline} (common, этап
 * 8C): invalid JSON / schema / business rule → DLT
 * {@code payments.events.dlt} (сразу); transient → bounded retry → DLT
 * (RETRY_EXHAUSTED). «Нет на складе» — бизнес-результат (InventoryFailed
 * опубликован), а не сбой.
 */
@Component
@ConditionalOnProperty(prefix = "app.kafka", name = "enabled", havingValue = "true")
public class KafkaPaymentsEventsListener {

    private static final Logger log = LoggerFactory.getLogger(KafkaPaymentsEventsListener.class);

    private final InventoryService inventoryService;
    private final KafkaConsumerPipeline pipeline;
    private final ObjectMapper objectMapper;

    public KafkaPaymentsEventsListener(InventoryService inventoryService,
                                       KafkaConsumerPipeline pipeline,
                                       ObjectMapper objectMapper) {
        this.inventoryService = inventoryService;
        this.pipeline = pipeline;
        this.objectMapper = objectMapper;
    }

    @KafkaListener(topics = KafkaConstants.PAYMENTS_EVENTS_TOPIC,
            groupId = KafkaConstants.INVENTORY_CONSUMER_GROUP,
            containerFactory = "kafkaListenerContainerFactory")
    public void onPaymentsEvents(ConsumerRecord<String, String> record, Acknowledgment ack) {
        String type = header(record, KafkaConstants.EVENT_TYPE_HEADER);
        if (!KafkaConstants.isKnownEventType(type)) {
            pipeline.unknownEventType(record, ack, type);
            return;
        }
        switch (type) {
            case KafkaConstants.EVENT_PAYMENT_COMPLETED -> pipeline.process(record, ack,
                    "PaymentCompleted",
                    json -> objectMapper.readValue(json, PaymentCompletedEvent.class),
                    // схема: обязательные поля
                    e -> EventValidation.first(
                            EventValidation.required("eventId", e.eventId()),
                            EventValidation.required("orderId", e.orderId()),
                            EventValidation.required("productId", e.productId()),
                            EventValidation.required("amount", e.amount())),
                    // бизнес: резервируемое количество — положительное
                    e -> EventValidation.positiveIfPresent("quantity", e.quantity()),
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
            // PaymentRefunded — для order-service (завершение компенсации)
            default -> pipeline.skip(record, ack);
        }
    }

    private static String header(ConsumerRecord<String, String> record, String name) {
        org.apache.kafka.common.header.Header h = record.headers().lastHeader(name);
        return h == null ? "" : new String(h.value(), StandardCharsets.UTF_8);
    }
}
