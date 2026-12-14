package com.example.mq.notification.events;

import com.example.mq.common.RabbitConstants;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Component;

/**
 * ЗАГЛУШКА (ветка learn, P3): обработчик FANOUT-событий (Rabbit) вырезан —
 * реализуется в задаче 02 (RabbitFanoutNotification).
 *
 * <p>Эталон (тег reference/v1.0):
 * <pre>git show reference/v1.0:notification-service/src/main/java/com/example/mq/notification/events/OrderEventListener.java</pre>
 *
 * <p>Как работало: notification-service подписан на FANOUT-очередь
 * notifications.order-created (копия ВСЕХ событий orders.fanout). Разбор
 * JSON, запись в NotificationLog, идемпотентность по eventId,
 * correlationId в MDC (задача 23), метрики ConsumerMetrics (задача 24).
 *
 * <p>У сервиса нет Kafka-режима — бён активен всегда.
 */
@Component
public class OrderEventListener {

    @RabbitListener(queues = RabbitConstants.NOTIFICATIONS_QUEUE, id = RabbitConstants.NOTIFICATIONS_QUEUE)
    public void onMessage(Message rawMessage) {
        throw new UnsupportedOperationException(
                "задача 02: обработать событие из FANOUT-очереди (Rabbit): записать уведомление в NotificationLog");
    }
}
