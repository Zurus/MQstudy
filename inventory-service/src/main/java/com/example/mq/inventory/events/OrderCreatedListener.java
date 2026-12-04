package com.example.mq.inventory.events;

import com.example.mq.common.OrderCreatedEvent;
import com.example.mq.common.RabbitConstants;
import com.example.mq.inventory.service.InventoryService;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;

/**
 * Consumer OrderCreated (этап 4): резервирует «товар» по событию заказа.
 *
 * <p>Очередь {@code inventory.order-created} (TOPIC exchange, binding
 * {@code order.created}). Уведомляет о результате событиями
 * {@code InventoryReserved}/{@code InventoryFailed}.
 *
 * <p>Надёжность сознательно УПРОЩЁНА (это потребитель «листать-и-логировать»,
 * а не критичный платёжный поток):
 * <ul>
 *   <li>ack-режим авто (auto-ack) — сообщение считается доставленным при
 *       получении; retry/DLQ-механики этапа 3 здесь не включены;</li>
 *   <li>любая ошибка (включая недоступность БД) логируется и ПРОГЛАТЫВАЕТСЯ:
 *       сбой inventory-service НЕ должен мешать доставке другим consumer'ам
 *       (payment, notification, audit) — у каждого своя очередь.</li>
 * </ul>
 *
 * <p>Исключение — «нет на складе» (InventorySimulator): это НЕ техническая
 * ошибка, а бизнес-результат → резерв FAILED, публикуется InventoryFailed,
 * сообщение корректно обработано.
 *
 * <p>Идемпотентность: повтор OrderCreated на уже зарезервированный заказ
 * логируется и не публикует дубль события (поиск по orderId).
 */
@Component
@ConditionalOnProperty(prefix = "app.rabbitmq", name = "enabled", havingValue = "true", matchIfMissing = true)
public class OrderCreatedListener {

    private static final Logger log = LoggerFactory.getLogger(OrderCreatedListener.class);

    private final ObjectMapper objectMapper;
    private final InventoryService inventoryService;

    public OrderCreatedListener(ObjectMapper objectMapper, InventoryService inventoryService) {
        this.objectMapper = objectMapper;
        this.inventoryService = inventoryService;
    }

    /**
     * Auto-ack: сообщение ack'ется брокером автоматически при доставке.
     * Ошибки внутри метода логируются и не бросаются — повторные доставки
     * через requeue/DLQ здесь не используются (см. Javadoc класса).
     */
    @RabbitListener(queues = RabbitConstants.INVENTORY_QUEUE)
    public void onMessage(Message rawMessage) {
        OrderCreatedEvent event = parse(rawMessage);
        if (event == null) {
            return; // poison-сообщение уже залогировано в parse()
        }
        try {
            inventoryService.processOrderCreated(event);
        } catch (Exception e) {
            // намеренно: сбой этого consumer'а не должен ронять доставку остальным
            log.error("Inventory processing FAILED for orderId={} (correlationId={}): {} — "
                    + "message acked anyway (simplified reliability, see Javadoc)",
                    event.orderId(), event.correlationId(), e.getMessage());
        }
    }

    /**
     * Парсим тело вручную (как и остальные consumer'ы проекта), чтобы битое
     * JSON было видной ошибкой, а не сюрпризом фреймворка.
     */
    private OrderCreatedEvent parse(Message rawMessage) {
        try {
            return objectMapper.readValue(rawMessage.getBody(), OrderCreatedEvent.class);
        } catch (Exception e) {
            log.error("Inventory poison message (cannot parse): body='{}' — "
                    + "will be acked (simplified reliability)",
                    new String(rawMessage.getBody(), StandardCharsets.UTF_8));
            return null;
        }
    }
}
