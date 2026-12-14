package com.example.mq.common.metrics;

import java.util.Set;
import org.springframework.scheduling.annotation.Scheduled;

/**
 * ЗАГЛУШКА (ветка learn, P4): лаг consumer group вырезан — вернётся в
 * задаче 26 (mq.consumer.lag).
 *
 * <p>Эталон (тег reference/v1.0):
 * <pre>git show reference/v1.0:common/src/main/java/com/example/mq/common/metrics/KafkaLagSampler.java</pre>
 *
 * <p>Было в эталоне: reader-only AdminClient (не consumer! не влияет на
 * group): число активных consumer'ов (describeConsumerGroups) и lag по
 * партициям темов (describeConsumerGroups + listOffsets: endOffset -
 * committed), метрики mq.consumer.lag / mq.consumer.active через
 * {@link ConsumerMetrics}; {@code @Scheduled} — при включённом scheduling.
 *
 * <p>Заглушка НЕ создаёт Kafka-клиенты; бёны sampler в сервисах пока
 * вырезаны, любой вызов {@link #sample()} бросает UnsupportedOperationException.
 */
public class KafkaLagSampler {

    /**
     * @param bootstrapServers адреса брокера;
     * @param groupId          consumer group, за которой следим;
     * @param topics           topics, которые group читает (lag по их партициям)
     */
    public KafkaLagSampler(String bootstrapServers, String groupId,
                           Set<String> topics, ConsumerMetrics metrics) {
        // заглушка: клиентов не создаём
    }

    /**
     * Одна выборка: lag по партициям + число активных consumer'ов группы.
     * Публична — её же вызывает {@code @Scheduled} и E2E-тесты (чтобы не
     * ждать интервала выборки).
     */
    @Scheduled(fixedDelayString = "${app.mq.metrics.sampler-interval:15000}",
            initialDelayString = "${app.mq.metrics.sampler-interval:15000}")
    public void sample() {
        throw new UnsupportedOperationException(
                "задача 26: выборка лага consumer group (mq.consumer.lag, mq.consumer.active)");
    }
}
