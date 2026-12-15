package com.example.mq.tasks.test;

import org.testcontainers.utility.DockerImageName;
import org.testcontainers.containers.KafkaContainer;

/**
 * Общий Kafka (KRaft, одиночный брокер) для интеграционных тестов
 * заданий (Testcontainers).
 *
 * <p>Образ совпадает с main (reference/v1.0): {@code apache/kafka:3.7.0}.
 *
 * <p>Использование:
 * <pre>
 * try (TestKafkaBroker kafka = TestKafkaBroker.start()) {
 *     apps.start(OrderApplication.class,
 *             "--app.rabbitmq.enabled=false",
 *             "--app.kafka.enabled=true",
 *             "--spring.kafka.bootstrap-servers=" + kafka.bootstrapServers(), ...);
 * }
 * </pre>
 */
public final class TestKafkaBroker implements AutoCloseable {

    /** Образ, как в main (reference/v1.0). */
    public static final String IMAGE = "apache/kafka:3.7.0";

    private final KafkaContainer container;

    private TestKafkaBroker(KafkaContainer container) {
        this.container = container;
    }

    /** Поднять одиночный KRaft-брокер. */
    public static TestKafkaBroker start() {
        KafkaContainer c = new KafkaContainer(DockerImageName.parse(IMAGE));
        c.start();
        return new TestKafkaBroker(c);
    }

    /** Адрес для clients и сервисов ({@code spring.kafka.bootstrap-servers}). */
    public String bootstrapServers() {
        return container.getBootstrapServers();
    }

    /** Доступ к контейнеру (расширенные настройки). */
    public KafkaContainer container() {
        return container;
    }

    @Override
    public void close() {
        if (container.isRunning()) {
            container.stop();
        }
    }
}
