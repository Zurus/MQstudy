package com.example.mq.audit.events;

import org.springframework.context.annotation.Configuration;

/**
 * ЗАГЛУШКА (ветка learn, P3): AMQP-настройки audit-service вырезаны —
 * вернутся в задаче 04 (RabbitOrderFlow: audit получает копию событий).
 *
 * <p>Эталон (тег reference/v1.0):
 * <pre>git show reference/v1.0:audit-service/src/main/java/com/example/mq/audit/events/RabbitConfig.java</pre>
 *
 * <p>Чего нет пока (было в эталоне): @Import(RabbitTopology), бёны
 * Jackson2JsonMessageConverter, ConsumerMetrics, RabbitConsumerSampler,
 * @EnableScheduling.
 */
@Configuration
public class RabbitConfig {
}
