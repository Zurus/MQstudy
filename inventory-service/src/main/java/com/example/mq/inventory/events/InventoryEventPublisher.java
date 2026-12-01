package com.example.mq.inventory.events;

import com.example.mq.common.InventoryFailedEvent;
import com.example.mq.common.InventoryReservedEvent;
import com.example.mq.common.RabbitConstants;
import com.example.mq.common.publishing.ConfirmingPublisher;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/**
 * Producer inventory-service (этап 4): InventoryReserved / InventoryFailed.
 *
 * Маршрутизация: TOPIC exchange (routing key inventory.reserved /
 * inventory.failed — функциональных потребителей нет, это «конец ветки»
 * сценария) + FANOUT (копия в audit-service).
 *
 * Publisher confirms как и у других producer'ов (этап 3).
 */
@Component
public class InventoryEventPublisher {

    private static final Logger log = LoggerFactory.getLogger(InventoryEventPublisher.class);

    private final ConfirmingPublisher publisher;

    public InventoryEventPublisher(ConfirmingPublisher publisher) {
        this.publisher = publisher;
    }

    public void publishInventoryReserved(InventoryReservedEvent event) {
        log.info("Publishing InventoryReserved (publisher confirms on): eventId={}, orderId={}, "
                        + "correlationId={} -> {} + {}",
                event.eventId(), event.orderId(), event.correlationId(),
                RabbitConstants.EXCHANGE, RabbitConstants.EXCHANGE_FANOUT);
        publisher.publish(RabbitConstants.EXCHANGE, RabbitConstants.INVENTORY_RESERVED_ROUTING_KEY,
                "InventoryReserved " + event.eventId(), event);
        publisher.publish(RabbitConstants.EXCHANGE_FANOUT, RabbitConstants.INVENTORY_RESERVED_ROUTING_KEY,
                "InventoryReserved " + event.eventId(), event);
    }

    public void publishInventoryFailed(InventoryFailedEvent event) {
        log.info("Publishing InventoryFailed (publisher confirms on): eventId={}, orderId={}, "
                        + "reason={}, correlationId={} -> {} + {}",
                event.eventId(), event.orderId(), event.reason(), event.correlationId(),
                RabbitConstants.EXCHANGE, RabbitConstants.EXCHANGE_FANOUT);
        publisher.publish(RabbitConstants.EXCHANGE, RabbitConstants.INVENTORY_FAILED_ROUTING_KEY,
                "InventoryFailed " + event.eventId(), event);
        publisher.publish(RabbitConstants.EXCHANGE_FANOUT, RabbitConstants.INVENTORY_FAILED_ROUTING_KEY,
                "InventoryFailed " + event.eventId(), event);
    }
}
