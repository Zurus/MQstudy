package com.example.mq.audit.events;

import com.example.mq.common.RabbitConstants;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Component;

/**
 * ЗАГЛУШКА (ветка learn, P3): обработчик FANOUT-событий аудита (Rabbit)
 * вырезан — реализуется в задаче 04 (RabbitOrderFlow).
 *
 * <p>Эталон (тег reference/v1.0):
 * <pre>git show reference/v1.0:audit-service/src/main/java/com/example/mq/audit/events/AuditListener.java</pre>
 *
 * <p>Как работало: audit-service подписан на FANOUT-очередь audit.events
 * (копия ВСЕХ событий orders.fanout). Разбор JSON, запись AuditEntry в БД,
 * идемпотентность по eventId, correlationId в MDC (задача 23),
 * метрики ConsumerMetrics (задача 24).
 *
 * <p>У сервиса нет Kafka-режима — бён активен всегда.
 */
@Component
public class AuditListener {

    @RabbitListener(queues = RabbitConstants.AUDIT_QUEUE, id = RabbitConstants.AUDIT_QUEUE)
    public void onMessage(Message rawMessage) {
        throw new UnsupportedOperationException(
                "задача 04: обработать событие из FANOUT-очереди (Rabbit): записать AuditEntry в журнал аудита");
    }
}
