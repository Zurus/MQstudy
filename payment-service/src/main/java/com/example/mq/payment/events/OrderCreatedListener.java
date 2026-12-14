package com.example.mq.payment.events;

import com.example.mq.common.RabbitConstants;
import com.rabbitmq.client.Channel;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import java.io.IOException;

/**
 * ЗАГЛУШКА (ветка learn, P3): обработчик OrderCreated (Rabbit) вырезан —
 * реализуется в задаче 01 (RabbitFirstMessage).
 *
 * <p>Эталон (тег reference/v1.0):
 * <pre>git show reference/v1.0:payment-service/src/main/java/com/example/mq/payment/events/OrderCreatedListener.java</pre>
 *
 * <p>Как работало: ручной ack (ackMode=MANUAL), создание платежа
 * (PaymentService), публикация PaymentCompleted через PaymentEventPublisher
 * (задача 03), retry-очередь (TTL/backoff, x-retry-count, задача 05),
 * идемпотентность по eventId, DLQ после исчерпания retry (задача 06),
 * correlationId в MDC (задача 23), метрики ConsumerMetrics (задача 24).
 */
@Component
@ConditionalOnProperty(prefix = "app.rabbitmq", name = "enabled", havingValue = "true", matchIfMissing = true)
public class OrderCreatedListener {

    @RabbitListener(queues = RabbitConstants.ORDER_CREATED_QUEUE, id = RabbitConstants.ORDER_CREATED_QUEUE, ackMode = "MANUAL")
    public void onOrderCreated(Message message, Channel channel) throws IOException {
        throw new UnsupportedOperationException(
                "задача 01: обработать OrderCreated (Rabbit): ручной ack, создать платёж, "
                        + "опубликовать PaymentCompleted (задача 03), идемпотентность по eventId");
    }
}
