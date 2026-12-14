package com.example.mq.inventory.events;

import com.example.mq.common.InventoryFailedEvent;
import com.example.mq.common.InventoryReservedEvent;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

/**
 * ЗАГЛУШКА (ветка learn, P3): RabbitMQ-публикатор inventory-service вырезан —
 * реализуется в задаче 03 (RabbitPaymentFlow: резерв + результат).
 *
 * <p>Эталон (тег reference/v1.0):
 * <pre>git show reference/v1.0:inventory-service/src/main/java/com/example/mq/inventory/events/RabbitInventoryEventPublisher.java</pre>
 *
 * <p>Как работало: публикация через {@code ConfirmingPublisher} в TOPIC
 * exchange orders.exchange (inventory.reserved / inventory.failed) + копия
 * в FANOUT orders.fanout для audit. Конец ветки — функциональных
 * consumer'ов этих событий в Rabbit-режиме нет.
 *
 * <p>Только RabbitMQ-транспорт. В Kafka-режиме активен
 * KafkaInventoryEventPublisher (не тронут до P4).
 */
@Component
@ConditionalOnProperty(prefix = "app.rabbitmq", name = "enabled", havingValue = "true", matchIfMissing = true)
public class RabbitInventoryEventPublisher implements InventoryEventPublisher {

    @Override
    public void publishInventoryReserved(InventoryReservedEvent event) {
        throw new UnsupportedOperationException(
                "задача 03: опубликовать InventoryReserved в RabbitMQ (TOPIC + копия в FANOUT для audit)");
    }

    @Override
    public void publishInventoryFailed(InventoryFailedEvent event) {
        throw new UnsupportedOperationException(
                "задача 03: опубликовать InventoryFailed в RabbitMQ (TOPIC + копия в FANOUT для audit)");
    }
}
