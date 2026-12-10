package com.example.mq.loadlab.lab;

import com.example.mq.common.errors.TransientException;
import com.example.mq.common.resilience.CircuitBreaker;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Этап 14: «шлюз» лаборатории без Kafka: детерминированные сбои,
 * circuit breaker (fail fast + защита), rate limiter (замедление).
 */
class GatewaySimulatorTest {

    private static LoadScenarioConfig cfg(LoadScenarioConfig.GatewayConfig g) {
        return new LoadScenarioConfig("unit", "localhost:1", "unit-topic", 1, 10,
                "unit-group", 1, LoadScenarioConfig.DEFAULT_MAX_POLL_RECORDS, 0,
                g, 0, 200);
    }

    @Test
    @DisplayName("failFirstN: первые N вызовов падают, дальше шлюж здоров")
    void failFirstNSucceedsAfterwards() {
        GatewaySimulator gw = new GatewaySimulator(
                cfg(new LoadScenarioConfig.GatewayConfig(0, 2, false, 5, 1000, 0, 0)));
        assertThatThrownBy(gw::call).isInstanceOf(TransientException.class);
        assertThatThrownBy(gw::call).isInstanceOf(TransientException.class);
        assertThat(gw.call()).isTrue();

        assertThat(gw.calls()).isEqualTo(3);
        assertThat(gw.failures()).isEqualTo(2);
        assertThat(gw.breakerState()).isEqualTo(CircuitBreaker.State.CLOSED);
    }

    @Test
    @DisplayName("breaker: после порога сбоев circuit OPEN, вызовы fast-fail БЕЗ обращения к шлюзу")
    void breakerOpensAndFastFails() {
        GatewaySimulator gw = new GatewaySimulator(
                cfg(new LoadScenarioConfig.GatewayConfig(0, 2, true, 2, 10_000, 0, 0)));
        // два сбоя -> порог (2) -> OPEN
        assertThatThrownBy(gw::call).isInstanceOf(TransientException.class);
        assertThatThrownBy(gw::call).isInstanceOf(TransientException.class);
        assertThat(gw.breakerState()).isEqualTo(CircuitBreaker.State.OPEN);
        // третий вызов: fail fast, шлюз НЕ вызывается
        assertThatThrownBy(gw::call)
                .isInstanceOf(TransientException.class)
                .isInstanceOf(com.example.mq.common.resilience.CircuitBreakerOpenException.class);
        assertThat(gw.calls()).as("реальных обращений к шлюзу ровно 2").isEqualTo(2);
        assertThat(gw.breakerRejected()).as("fail-fast отказы посчитаны").isEqualTo(1);
        assertThat(gw.maxBreakerState()).isEqualTo(CircuitBreaker.State.OPEN);
    }

    @Test
    @DisplayName("rate limiter: поток вызовов зажат в пределах permits/sec")
    void rateLimiterSlowsDown() {
        // 20 permits/sec, burst 2: 20 вызовов должны занять не меньше ~0.8 c
        GatewaySimulator gw = new GatewaySimulator(
                cfg(new LoadScenarioConfig.GatewayConfig(0, 0, false, 5, 1000, 20, 2)));
        long start = System.currentTimeMillis();
        for (int i = 0; i < 20; i++) {
            assertThat(gw.call()).isTrue();
        }
        long took = System.currentTimeMillis() - start;
        assertThat(took).as("лимитер растянул 20 вызовов (~0.9 с по token bucket)")
                .isGreaterThanOrEqualTo(600);
        assertThat(gw.acquireWaitMs()).as("потоки реально ждали токены").isPositive();
        assertThat(gw.calls()).isEqualTo(20);
    }
}
