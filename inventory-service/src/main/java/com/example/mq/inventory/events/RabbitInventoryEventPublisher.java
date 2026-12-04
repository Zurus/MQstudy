package com.example.mq.inventory.events;

import com.example.mq.common.InventoryFailedEvent;
import com.example.mq.common.InventoryReservedEvent;
import com.example.mq.common.RabbitConstants;
import com.example.mq.common.publishing.ConfirmingPublisher;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

/**
 * Producer inventory-service (этап 4): InventoryReserved / InventoryFailed.
 *
 * <p>Маршрутизация: TOPIC exchange (routing key inventory.reserved /
 * inventory.failed — функциональных потребителей нет, это «конец ветки»
 * сценария в Rabbit-режиме) + FANOUT (копия в audit-service).
 *
 * <p>Publisher confirms как и у других producer'ов (этап 3): без
 * подтверждения — EventPublishException, и транзакция резерва
 * откатится (состояние + событие не расходятся).
 *
 * <p>Активен при {@code app.rabbitmq.enabled=true} (дефолт); в Kafka-режиме
 * (этап 8) его заменяет {@link KafkaInventoryEventPublisher}.
 */
@Component
@ConditionalOnProperty(prefix = "app.rabbitmq", name = "enabled", havingValue = "true", matchIfMissing = true)
public class RabbitInventoryEventPublisher implements InventoryEventPublisher {

    private static final Logger log = LoggerFactory.getLogger(RabbitInventoryEventPublisher.class);

    private final ConfirmingPublisher publisher;

    public RabbitInventoryEventPublisher(ConfirmingPublisher publisher) {
        this.publisher = publisher;
    }

    @Override
    public void publishInventoryReserved(InventoryReservedEvent event) {
        log.info("Publishing InventoryReserved (publisher confirms on): eventId={}, orderId={}, "
                        + "product={}, qty={}, correlationId={} -> {} + {}",
                event.eventId(), event.orderId(), event.productId(), event.quantity(),
                event.correlationId(),
                RabbitConstants.EXCHANGE, RabbitConstants.EXCHANGE_FANOUT);
        publisher.publish(RabbitConstants.EXCHANGE, RabbitConstants.INVENTORY_RESERVED_ROUTING_KEY,
                "InventoryReserved " + event.eventId(), event);
        publisher.publish(RabbitConstants.EXCHANGE_FANOUT, RabbitConstants.INVENTORY_RESERVED_ROUTING_KEY,
                "InventoryReserved " + event.eventId(), event);
    }

    @Override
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
