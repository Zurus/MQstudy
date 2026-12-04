package com.example.mq.inventory.events;

import com.example.mq.common.InventoryFailedEvent;
import com.example.mq.common.InventoryReservedEvent;

/**
 * Порт публикации событий инвентаря (этап 8).
 *
 * <p>Реализации (включается ровно одна, как и у других сервисов):
 * <ul>
 *   <li>{@link RabbitInventoryEventPublisher} — RabbitMQ (этап 4, дефолт):
 *       TOPIC exchange (inventory.reserved / inventory.failed) + копия в
 *       FANOUT для audit;</li>
 *   <li>{@link KafkaInventoryEventPublisher} — Kafka (этап 8, saga):
 *       topic inventory.events, key = orderId, тип события — заголовок
 *       x-event-type.</li>
 * </ul>
 */
public interface InventoryEventPublisher {

    void publishInventoryReserved(InventoryReservedEvent event);

    void publishInventoryFailed(InventoryFailedEvent event);
}
