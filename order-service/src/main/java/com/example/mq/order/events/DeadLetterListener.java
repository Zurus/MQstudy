package com.example.mq.order.events;

import com.example.mq.common.RabbitConstants;
import com.rabbitmq.client.Channel;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import java.io.IOException;

/**
 * ЗАГЛУШКА (ветка learn, P3): обработчик dead-letter queue (Rabbit) вырезан —
 * реализуется в задаче 06 (RabbitDLQ).
 *
 * <p>Эталон (тег reference/v1.0):
 * <pre>git show reference/v1.0:order-service/src/main/java/com/example/mq/order/events/DeadLetterListener.java</pre>
 *
 * <p>Как работало: сюда попадают сообщения, отклонённые без requeue
 * (non-retryable, poison) и после исчерпания retry (последний
 * basicNack requeue=false). Обработчик ЛОГИРУЕТ сообщение
 * (x-death: причина, исходный exchange/routing key, счётчик попыток)
 * и ack'ит; автоматическая републикация — не цель (задача 06),
 * correlationId в MDC (задача 23).
 */
@Component
@ConditionalOnProperty(prefix = "app.rabbitmq", name = "enabled", havingValue = "true", matchIfMissing = true)
public class DeadLetterListener {

    @RabbitListener(queues = RabbitConstants.DLQ, id = RabbitConstants.DLQ, ackMode = "MANUAL")
    public void onDeadLetter(Message message, Channel channel) throws IOException {
        throw new UnsupportedOperationException(
                "задача 06: обработать dead letter (Rabbit): залогировать x-death и ack");
    }
}
