package com.example.mq.common.metrics;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.connection.Connection;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.listener.SimpleMessageListenerContainer;
import org.springframework.amqp.rabbit.listener.RabbitListenerEndpointRegistry;
import org.springframework.scheduling.annotation.Scheduled;

import java.io.IOException;
import java.util.List;

/**
 * Этап 8E: периодическая выборка метрик RabbitMQ-side:
 *
 * <ul>
 *   <li>{@code mq.queue.depth} — сколько READY-сообщений в очередях сервиса
 *       (AMQP-аналог consumer lag: брокер уже доставил producer'у, а
 *       consumer ещё не взял/не подтвердил). Измеряется напрямую через
 *       AMQP-протокол ({@code Channel.messageCount}) — без management API;</li>
 *   <li>{@code mq.consumer.active} — сколько потоков-consumer'ов
 *       listener-контейнера реально активны (Spring поднимает до
 *       max-concurrency при нагрузке).</li>
 * </ul>
 *
 * <p>Бэны создаются RabbitConfig'ом сервиса (список очередей — знание
 * сервиса), {@code @Scheduled} — через {@code @EnableScheduling} там же.
 * Брокер недоступен — WARN, метрика держит последнее значение.
 */
public class RabbitConsumerSampler {

    private static final Logger log = LoggerFactory.getLogger(RabbitConsumerSampler.class);

    private final ConnectionFactory connectionFactory;
    private final RabbitListenerEndpointRegistry registry;
    private final List<String> queues;
    private final ConsumerMetrics metrics;

    public RabbitConsumerSampler(ConnectionFactory connectionFactory,
                                 RabbitListenerEndpointRegistry registry,
                                 List<String> queues,
                                 ConsumerMetrics metrics) {
        this.connectionFactory = connectionFactory;
        this.registry = registry;
        this.queues = List.copyOf(queues);
        this.metrics = metrics;
    }

    /** Одна выборка: глубина очередей + активные consumer'ы. */
    @Scheduled(fixedDelayString = "${app.mq.metrics.sampler-interval:15000}",
            initialDelayString = "${app.mq.metrics.sampler-interval:15000}")
    public void sample() {
        int active = 0;
        for (String queue : queues) {
            var container = registry.getListenerContainer(queue);
            if (container instanceof SimpleMessageListenerContainer simple) {
                active += simple.getActiveConsumerCount();
            }
        }
        metrics.setActiveConsumers(active);

        try (Connection connection = connectionFactory.createConnection();
             com.rabbitmq.client.Channel channel = connection.createChannel(false)) {
            for (String queue : queues) {
                metrics.setQueueDepth(queue, channel.messageCount(queue));
            }
        } catch (IOException | java.util.concurrent.TimeoutException | RuntimeException e) {
            // Брокер временно недоступен — глубина сохранит последнее
            // значение; sampler продолжит выборку в следующем интервале.
            log.warn("RabbitMQ queue depth sampling failed (will retry next interval): {}",
                    e.toString());
        }
    }
}
