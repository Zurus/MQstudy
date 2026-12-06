package com.example.mq.common.metrics;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Этап 9: unit-тесты ProducerMetrics — счётчик отправленных (подтверждённых
 * брокером) сообщений mq.producer.messages.sent:
 *
 * <ul>
 *   <li>растёт на 1 за подтверждённую публикацию;</li>
 *   <li>тег destination различает топик/exchange (одна метрика — все
 *       направления сервиса);</li>
 *   <li>totalSent — сумма по всем destination (для тестов).</li>
 * </ul>
 */
class ProducerMetricsTest {

    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private final ProducerMetrics metrics = new ProducerMetrics(registry, "test-service");

    @Test
    void recordSent_incrementsCounter_perDestination() {
        metrics.recordSent("orders.events");
        metrics.recordSent("orders.events");
        metrics.recordSent("payments.events");

        assertThat(count("orders.events")).isEqualTo(2);
        assertThat(count("payments.events")).isEqualTo(1);
        assertThat(metrics.totalSent()).isEqualTo(3);
    }

    @Test
    void metricCarriesServiceTag() {
        metrics.recordSent("orders.events");

        io.micrometer.core.instrument.Counter c =
                registry.find("mq.producer.messages.sent")
                        .tags("service", "test-service", "destination", "orders.events")
                        .counter();
        assertThat(c).isNotNull();
        assertThat(c.getId().getDescription())
                .contains("confirmed by the broker");
    }

    private double count(String destination) {
        return registry.find("mq.producer.messages.sent")
                .tags("service", "test-service", "destination", destination)
                .counter().count();
    }
}
