package com.example.mq.order.events;

import com.example.mq.common.InventoryFailedEvent;
import com.example.mq.common.InventoryReservedEvent;
import com.example.mq.common.KafkaConstants;
import com.example.mq.common.dlq.EventValidation;
import com.example.mq.common.dlq.KafkaConsumerPipeline;
import com.example.mq.order.service.OrderService;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;

/**
 * Этап 8 (saga, расширено 8C): consumer order-service для topic
 * {@code inventory.events} (consumer group {@code orders-inventory-group}).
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
 * <p>Идемпотентность: каждый eventId — ОДИН раз (маркер
 * processed_saga_events в той же транзакции, OrderService); повтор
 * InventoryFailed НЕ запускает вторую компенсацию.
 *
 * <p>Механика ошибки — общий {@link KafkaConsumerPipeline} (этап 8C):
 * poison / unknown-type / retry-exhausted / non-retryable → DLT
 * {@code inventory.events.dlt}. Этап 8D: процессинг через конверт
 * (processVersioned) — версия схемы проверяется по EventContracts.
 */
@Component
@ConditionalOnProperty(prefix = "app.kafka", name = "enabled", havingValue = "true")
public class KafkaInventoryEventsListener {

    private static final Logger log = LoggerFactory.getLogger(KafkaInventoryEventsListener.class);

    private final OrderService orderService;
    private final KafkaConsumerPipeline pipeline;
    private final ObjectMapper objectMapper;

    public KafkaInventoryEventsListener(OrderService orderService,
                                        @Qualifier("inventoryEventsPipeline") KafkaConsumerPipeline pipeline,
                                        ObjectMapper objectMapper) {
        this.orderService = orderService;
        this.pipeline = pipeline;
        this.objectMapper = objectMapper;
    }

    @KafkaListener(topics = KafkaConstants.INVENTORY_EVENTS_TOPIC,
            groupId = KafkaConstants.ORDERS_INVENTORY_CONSUMER_GROUP,
            containerFactory = "kafkaListenerContainerFactory")
    public void onInventoryEvents(ConsumerRecord<String, String> record, Acknowledgment ack) {
        String type = header(record, KafkaConstants.EVENT_TYPE_HEADER);
        if (!KafkaConstants.isKnownEventType(type)) {
            pipeline.unknownEventType(record, ack, type);
            return;
        }
        switch (type) {
            case KafkaConstants.EVENT_INVENTORY_RESERVED -> pipeline.processVersioned(record, ack,
                    "InventoryReserved", InventoryReservedEvent.class,
                    e -> EventValidation.first(
                            EventValidation.required("eventId", e.eventId()),
                            EventValidation.required("orderId", e.orderId())),
                    null,
                    event -> {
                        orderService.handleInventoryReserved(event);
                        log.info("InventoryReserved handled (offset committed): orderId={}, "
                                + "correlationId={}", event.orderId(), event.correlationId());
                    });
            case KafkaConstants.EVENT_INVENTORY_FAILED -> pipeline.processVersioned(record, ack,
                    "InventoryFailed", InventoryFailedEvent.class,
                    e -> EventValidation.first(
                            EventValidation.required("eventId", e.eventId()),
                            EventValidation.required("orderId", e.orderId()),
                            EventValidation.required("reason", e.reason())),
                    null,
                    event -> {
                        orderService.handleInventoryFailed(event);
                        log.info("InventoryFailed handled (offset committed): orderId={}, "
                                + "reason={}, correlationId={}",
                                event.orderId(), event.reason(), event.correlationId());
                    });
            default -> pipeline.skip(record, ack);
        }
    }

    private static String header(ConsumerRecord<String, String> record, String name) {
        org.apache.kafka.common.header.Header h = record.headers().lastHeader(name);
        return h == null ? "" : new String(h.value(), StandardCharsets.UTF_8);
    }
}
