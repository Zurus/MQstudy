package com.example.mq.inventory.events;

import com.example.mq.common.RabbitConstants;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

/**
 * ЗАГЛУШКА (ветка learn, P3): обработчик OrderCreated (Rabbit) вырезан —
 * реализуется в задаче 03 (RabbitPaymentFlow: резерв товара).
 *
 * <p>Эталон (тег reference/v1.0):
 * <pre>git show reference/v1.0:inventory-service/src/main/java/com/example/mq/inventory/events/OrderCreatedListener.java</pre>
 *
 * <p>Как работало: разбор JSON (битое сообщение -> DLQ), резерв товара
 * (InventoryService.processOrderCreated), публикация результата
 * (InventoryReserved/InventoryFailed) через RabbitInventoryEventPublisher,
 * идемпотентность по eventId, correlationId в MDC (задача 23),
 * метрики ConsumerMetrics (задача 24).
 */
@Component
@ConditionalOnProperty(prefix = "app.rabbitmq", name = "enabled", havingValue = "true", matchIfMissing = true)
public class OrderCreatedListener {

    @RabbitListener(queues = RabbitConstants.INVENTORY_QUEUE, id = RabbitConstants.INVENTORY_QUEUE)
    public void onMessage(Message rawMessage) {
        throw new UnsupportedOperationException(
                "задача 03: обработать OrderCreated (Rabbit): зарезервировать товар, "
                        + "опубликовать InventoryReserved/InventoryFailed");
    }
}
