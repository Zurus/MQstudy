package com.example.mq.common.metrics;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tags;

/**
 * Этап 9: метрики ПРОДЮСЕРОВ (отправленные сообщения).
 *
 * <p>Единственный счётчик проекта «что ушло в брокер»:
 *
 * <ul>
 *   <li>{@code mq.producer.messages.sent} (counter, теги service, destination)
 *       — количество опубликованных и ПОДТВЕРЖДЁННЫХ брокером сообщений:
 *       RabbitMQ — после publisher confirm (ConfirmingPublisher),
 *       Kafka — после acks=all (Kafka*-publisher). destination — топик
 *       (Kafka) или exchange (RabbitMQ). Неподтверждённая публикация
 *       бросает EventPublishException и счётчик НЕ растёт — метрика
 *       совпадает с «достоверно доставлено».</li>
 * </ul>
 *
 * <p>Чтение (Grafana): rate(mq_producer_messages_sent_total) по service —
 * «сколько событий сервис генерирует»; сравнение sent (producer A) и
 * received (consumer B) по одному сценарию показывает доставку end-to-end.
 *
 * <p>Экземпляр — на сервис (тег service), как у {@link ConsumerMetrics};
 * передаётся publisher'ам (RabbitConfig/KafkaConfig сервисов).
 */
public class ProducerMetrics {

    private final MeterRegistry registry;
    private final String service;

    public ProducerMetrics(MeterRegistry registry, String service) {
        this.registry = registry;
        this.service = service;
    }

    /**
     * Успешно опубликованное (подтверждённое брокером) сообщение.
     *
     * @param destination топик Kafka или exchange RabbitMQ
     */
    public void recordSent(String destination) {
        Counter.builder("mq.producer.messages.sent")
                .tags(Tags.of("service", service, "destination", destination))
                .description("Messages published and confirmed by the broker")
                .register(registry)
                .increment();
    }

    /** Чтение для тестов: всего отправлено с запуска (все destination). */
    public long totalSent() {
        return (long) registry.find("mq.producer.messages.sent")
                .tags("service", service)
                .counters().stream()
                .mapToDouble(c -> c.count())
                .sum();
    }
}
