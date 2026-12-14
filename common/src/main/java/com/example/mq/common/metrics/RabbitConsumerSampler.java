package com.example.mq.common.metrics;

import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.listener.RabbitListenerEndpointRegistry;
import org.springframework.scheduling.annotation.Scheduled;

import java.util.List;

/**
 * ЗАГЛУШКА (ветка learn, P5b): выборка метрик RabbitMQ-side вырезана —
 * вернётся в задаче 26 (mq.queue.depth, mq.consumer.active).
 *
 * <p>Эталон (тег reference/v1.0):
 * <pre>git show reference/v1.0:common/src/main/java/com/example/mq/common/metrics/RabbitConsumerSampler.java</pre>
 *
 * <p>Было в эталоне: {@code @Scheduled} выборка глубины очередей
 * (Channel.messageCount, AMQP — без management API) и числа активных
 * потоков listener-контейнера в {@link ConsumerMetrics}.
 *
 * <p>Заглушка сохраняет публичный API (бёны в RabbitConfig'ах сервисов),
 * не ходит в брокер: {@link #sample()} бросает UnsupportedOperationException.
 */
public class RabbitConsumerSampler {

    public RabbitConsumerSampler(ConnectionFactory connectionFactory,
                                 RabbitListenerEndpointRegistry registry,
                                 List<String> queues,
                                 ConsumerMetrics metrics) {
        // заглушка: в брокер не ходим
    }

    /** Одна выборка: глубина очередей + активные consumer'ы. */
    @Scheduled(fixedDelayString = "${app.mq.metrics.sampler-interval:15000}",
            initialDelayString = "${app.mq.metrics.sampler-interval:15000}")
    public void sample() {
        throw new UnsupportedOperationException(
                "задача 26: выборка mq.queue.depth / mq.consumer.active (RabbitMQ)");
    }
}
