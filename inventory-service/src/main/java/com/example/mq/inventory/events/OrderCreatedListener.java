package com.example.mq.inventory.events;

import com.example.mq.common.OrderCreatedEvent;
import com.example.mq.common.RabbitConstants;
import com.example.mq.common.metrics.ConsumerMetrics;
import com.example.mq.common.observation.CorrelationContext;
import com.example.mq.inventory.service.InventoryService;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.time.Duration;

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
 *
 * <p>Этап 9: correlationId из AMQP-заголовка (fallback — поле JSON) попадает
 * в MDC на время обработки (логи несут [cid:...]); метрики received/
 * processed через ConsumerMetrics (может быть null — упрощённые тесты).
 */
@Component
@ConditionalOnProperty(prefix = "app.rabbitmq", name = "enabled", havingValue = "true", matchIfMissing = true)
public class OrderCreatedListener {

    private static final Logger log = LoggerFactory.getLogger(OrderCreatedListener.class);

    private final ObjectMapper objectMapper;
    private final InventoryService inventoryService;
    /** Этап 9: метрики consumer'а (mq.consumer.*); null — без метрик (тесты). */
    private final ConsumerMetrics consumerMetrics;

    public OrderCreatedListener(ObjectMapper objectMapper, InventoryService inventoryService) {
        this(objectMapper, inventoryService, null);
    }

    /** Этап 9: конструктор с ConsumerMetrics (инжектится из RabbitConfig). */
    public OrderCreatedListener(ObjectMapper objectMapper, InventoryService inventoryService,
                                ConsumerMetrics consumerMetrics) {
        this.objectMapper = objectMapper;
        this.inventoryService = inventoryService;
        this.consumerMetrics = consumerMetrics;
    }

    /**
     * Auto-ack: сообщение ack'ется брокером автоматически при доставке.
     * Ошибки внутри метода логируются и не бросаются — повторные доставки
     * через requeue/DLQ здесь не используются (см. Javadoc класса).
     */
    @RabbitListener(queues = RabbitConstants.INVENTORY_QUEUE, id = RabbitConstants.INVENTORY_QUEUE)
    public void onMessage(Message rawMessage) {
        // Этап 9: correlationId в MDC на всё время обработки (finally —
        // обязательно: поток listener'а переиспользуется)
        CorrelationContext.begin(CorrelationContext.fromRabbit(rawMessage));
        if (consumerMetrics != null) {
            consumerMetrics.recordReceived();
        }
        long startNanos = System.nanoTime();
        try {
            onMessageInternal(rawMessage, startNanos);
        } finally {
            CorrelationContext.end();
        }
    }

    private void onMessageInternal(Message rawMessage, long startNanos) {
        OrderCreatedEvent event = parse(rawMessage);
        if (event == null) {
            // poison-сообщение уже залогировано в parse(); исход — error
            if (consumerMetrics != null) {
                consumerMetrics.recordProcessed("error");
                consumerMetrics.recordError("poison");
            }
            return;
        }
        try {
            inventoryService.processOrderCreated(event);
            if (consumerMetrics != null) {
                consumerMetrics.recordProcessing("OrderCreated", "success",
                        Duration.ofNanos(System.nanoTime() - startNanos));
                consumerMetrics.recordProcessed("success");
            }
        } catch (Exception e) {
            // намеренно: сбой этого consumer'а не должен ронять доставку остальным
            log.error("Inventory processing FAILED for orderId={} (correlationId={}): {} — "
                    + "message acked anyway (simplified reliability, see Javadoc)",
                    event.orderId(), event.correlationId(), e.getMessage());
            if (consumerMetrics != null) {
                consumerMetrics.recordProcessing("OrderCreated", "error",
                        Duration.ofNanos(System.nanoTime() - startNanos));
                consumerMetrics.recordProcessed("error");
                consumerMetrics.recordError("unexpected");
            }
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
