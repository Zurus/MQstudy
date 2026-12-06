package com.example.mq.common.metrics;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.ConsumerGroupDescription;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;

import java.time.Duration;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/**
 * Этап 8E: периодическая выборка consumer lag (Kafka) для
 * {@code mq.consumer.lag} и {@code mq.consumer.active}.
 *
 * <p>Consumer lag — сколько записей ЕЩЁ НЕ ЗАКОММИЧЕНО:
 * {@code lag = endOffset(topic, partition) - committedOffset(group, topic, partition)}.
 * В этом проекте offset коммитится только ПОСЛЕ успешной обработки
 * (manual ack, этап 5), поэтому lag — это ровно «сколько работы осталось»,
 * прямой аналог глубины очереди в RabbitMQ. При медленном consumer
 * producer быстрее — lag РАСТЁТ; consumer догнал — lag → 0.
 *
 * <p>Как измеряем (каждый {@code sample()}):
 * <ol>
 *   <li>{@code describeConsumerGroups(group)} — члены группы
 *       (число активных consumer'ов группы; при rebalance — кто и сколько
 *       партиций держит);</li>
 *   <li>{@code listConsumerGroupOffsets(group)} — закоммиченные offset'ы;</li>
 *   <li>{@code listOffsets(TOPIC_END)} по всем партициям топиков — «хвост»
 *       лога; lag = end - committed (committed ещё нет — считаем от 0,
 *       т.к. auto.offset.reset=earliest).</li>
 * </ol>
 *
 * <p>Admin-соединение открывается на время одного sample'а (учебный
 * масштаб: один запрос раз в 15s — дешевле держать второй канал открытым).
 * Ошибки (брокер недоступен) логируются WARN и НЕ роняют sampler:
 * метрика сохранит последнее значение.
 *
 * <p>Бён объявляется KafkaConfig'ом сервиса (group id + тематика топика
 * — знания конкретного сервиса), {@code @Scheduled} работает через
 * {@code @EnableScheduling} в том же KafkaConfig.
 */
public class KafkaLagSampler {

    private static final Logger log = LoggerFactory.getLogger(KafkaLagSampler.class);

    private final String bootstrapServers;
    private final String groupId;
    private final Set<String> topics;
    private final ConsumerMetrics metrics;
    private final Duration timeout;

    /**
     * @param bootstrapServers адреса брокера;
     * @param groupId          consumer group, за которой следим;
     * @param topics           topics, которые group читает (lag по их партициям)
     */
    public KafkaLagSampler(String bootstrapServers, String groupId,
                           Set<String> topics, ConsumerMetrics metrics) {
        this.bootstrapServers = bootstrapServers;
        this.groupId = groupId;
        this.topics = Set.copyOf(topics);
        this.metrics = metrics;
        this.timeout = Duration.ofSeconds(10);
    }

    /**
     * Одна выборка: lag по партициям + число активных consumer'ов группы.
     * Публична — её же вызывает {@code @Scheduled} и E2E-тесты (чтобы не
     * ждать интервала выборки).
     */
    @Scheduled(fixedDelayString = "${app.mq.metrics.sampler-interval:15000}",
            initialDelayString = "${app.mq.metrics.sampler-interval:15000}")
    public void sample() {
        try {
            Map<String, Object> props = new HashMap<>();
            props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
            props.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, 8_000);
            props.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 9_000);
            try (Admin admin = Admin.create(props)) {

                // 1) группа: активные consumer'ы = члены группы
                Map<String, ConsumerGroupDescription> groups =
                        admin.describeConsumerGroups(Set.of(groupId))
                                .all()
                                .get(10, TimeUnit.SECONDS);
                int members = 0;
                for (ConsumerGroupDescription g : groups.values()) {
                    members += g.members().size();
                }
                metrics.setActiveConsumers(members);

                // 2) закоммиченные offset'ы группы
                Map<TopicPartition, OffsetAndMetadata> committed =
                        admin.listConsumerGroupOffsets(groupId)
                                .partitionsToOffsetAndMetadata()
                                .get(10, TimeUnit.SECONDS);

                // 3) конец лога по всем партициям наших топиков
                Set<TopicPartition> partitions = partitionsOf(admin);
                Map<TopicPartition, Long> endOffsets = new HashMap<>();
                if (!partitions.isEmpty()) {
                    Map<TopicPartition, OffsetSpec> spec = new HashMap<>();
                    for (TopicPartition tp : partitions) {
                        spec.put(tp, OffsetSpec.latest());
                    }
                    Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> offsets =
                            admin.listOffsets(spec).all().get(10, TimeUnit.SECONDS);
                    for (Map.Entry<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> e
                            : offsets.entrySet()) {
                        endOffsets.put(e.getKey(), e.getValue().offset());
                    }
                }

                // 4) lag = end - committed (committed нет — от 0: earliest)
                Set<TopicPartition> all = new HashSet<>(partitions);
                all.addAll(committed.keySet());
                for (TopicPartition tp : all) {
                    long end = endOffsets.getOrDefault(tp, 0L);
                    OffsetAndMetadata c = committed.get(tp);
                    long committedOffset = c == null ? 0L : c.offset();
                    metrics.setLag(tp.topic(), tp.partition(), end - committedOffset);
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (Exception e) {
            // Брокер/административный API временно недоступен — метрика
            // сохранит последнее значение; sampler живёт дальше.
            log.warn("Kafka lag sampling failed for group {} (will retry next interval): {}",
                    groupId, e.toString());
        }
    }

    /** Все партиции наших топиков (describeTopics). */
    private Set<TopicPartition> partitionsOf(Admin admin) throws Exception {
        Map<String, TopicDescription> byTopic =
                admin.describeTopics(topics).all().get(10, TimeUnit.SECONDS);
        Set<TopicPartition> result = new HashSet<>();
        for (Map.Entry<String, TopicDescription> e : byTopic.entrySet()) {
            for (TopicPartitionInfo p : e.getValue().partitions()) {
                result.add(new TopicPartition(e.getKey(), p.partition()));
            }
        }
        return result;
    }
}
