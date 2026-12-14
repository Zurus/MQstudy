package com.example.mq.notification.events;

import org.springframework.context.annotation.Configuration;

/**
 * ЗАГЛУШКА (ветка learn, P3): AMQP-настройки notification-service вырезаны —
 * вернутся в задаче 02 (RabbitFanoutNotification: FANOUT-копия событий).
 *
 * <p>Эталон (тег reference/v1.0):
 * <pre>git show reference/v1.0:notification-service/src/main/java/com/example/mq/notification/events/RabbitConfig.java</pre>
 *
 * <p>Чего нет пока (было в эталоне): @Import(RabbitTopology), бёны
 * Jackson2JsonMessageConverter, ConsumerMetrics, RabbitConsumerSampler,
 * @EnableScheduling.
 */
@Configuration
public class RabbitConfig {
}
