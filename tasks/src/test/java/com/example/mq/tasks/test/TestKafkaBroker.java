package com.example.mq.tasks.test;

import org.testcontainers.utility.DockerImageName;
import org.testcontainers.containers.KafkaContainer;

import java.time.Duration;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.common.KafkaException;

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

    /**
     * Остановить брокер (сценарии «Kafka мёртва»: события должны копиться
     * в outbox/DLT, а не теряться). Данные в контейнере сохраняются.
     */
    public void stop() {
        if (container.isRunning()) {
            container.stop();
        }
    }

    /** Запустить брокер обратно (те же данные). */
    public void startBroker() {
        if (!container.isRunning()) {
            try {
                container.start();
            } catch (KafkaException e) {
                // «container is already started» — гонка при повторном вызове
                if (!container.isRunning()) {
                    throw e;
                }
            }
        }
    }

    /** Ждать, пока брокер снова принимает запросы (describeTopics). */
    public void awaitBrokerUp(Duration atMost) {
        long deadline = System.nanoTime() + atMost.toNanos();
        while (System.nanoTime() < deadline) {
            if (brokerUp()) {
                return;
            }
            try {
                Thread.sleep(500);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
        }
        throw new IllegalStateException("broker не ответил за " + atMost
                + " после рестарта (describeTopics " + bootstrapServers() + ")");
    }

    /** Брокер отвечает (describeTopics существующей темы). */
    public boolean brokerUp() {
        try (Admin admin = Admin.create(Map.of(
                "bootstrap.servers", bootstrapServers()))) {
            admin.describeTopics(Set.of("orders.events")).all().get(5, TimeUnit.SECONDS);
            return true;
        } catch (Exception e) {
            return false;
        }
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
