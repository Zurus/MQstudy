package com.example.mq.common;

import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Настройки MQ (этап 3): значения по умолчанию и exponential backoff.
 */
class MqPropertiesTest {

    @Test
    void defaults_shouldBeSane() {
        MqProperties properties = new MqProperties();

        assertThat(properties.getConfirmTimeout()).isEqualTo(Duration.ofSeconds(5));
        assertThat(properties.getRetry().getMaxRetries()).isEqualTo(3);
        assertThat(properties.getRetry().getBackoffBase()).isEqualTo(Duration.ofSeconds(1));
        // Этап 14: защиты зависимостей по умолчанию ВЫКЛЮЧЕНЫ
        // (включаются сервисами в соответствующих профилях)
        assertThat(properties.getRateLimit().isEnabled()).isFalse();
        assertThat(properties.getCircuitBreaker().isEnabled()).isFalse();
        assertThat(properties.getCircuitBreaker().getFailureThreshold()).isEqualTo(5);
        assertThat(properties.getCircuitBreaker().getOpenDuration()).isEqualTo(Duration.ofSeconds(10));
    }

    @Test
    void backoff_shouldBeExponential() {
        MqProperties properties = new MqProperties();

        // задержка = base * 2^attempt: 1s, 2s, 4s (при base=1s)
        assertThat(properties.getRetry().backoffMillis(0)).isEqualTo(1000);
        assertThat(properties.getRetry().backoffMillis(1)).isEqualTo(2000);
        assertThat(properties.getRetry().backoffMillis(2)).isEqualTo(4000);
        assertThat(properties.getRetry().backoffMillis(3)).isEqualTo(8000);
    }

    @Test
    void backoff_shouldRespectCustomBase() {
        MqProperties properties = new MqProperties();
        properties.getRetry().setBackoffBase(Duration.ofMillis(100));

        assertThat(properties.getRetry().backoffMillis(0)).isEqualTo(100);
        assertThat(properties.getRetry().backoffMillis(1)).isEqualTo(200);
        assertThat(properties.getRetry().backoffMillis(2)).isEqualTo(400);
    }

    @Test
    void backoff_shouldNotOverflowForLargeAttempts() {
        MqProperties properties = new MqProperties();

        // защита от сдвига вперёд int-переполнения
        assertThat(properties.getRetry().backoffMillis(25)).isPositive();
    }
}
