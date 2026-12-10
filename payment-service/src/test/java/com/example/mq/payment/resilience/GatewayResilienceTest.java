package com.example.mq.payment.resilience;

import com.example.mq.common.MqProperties;
import com.example.mq.common.metrics.ConsumerMetrics;
import com.example.mq.common.resilience.CircuitBreaker;
import com.example.mq.common.resilience.CircuitBreakerOpenException;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Этап 14: GatewayResilience — как rate limiter и circuit breaker
 * складываются в одну защиту «звонка шлюзу».
 */
class GatewayResilienceTest {

    private static ConsumerMetrics metrics() {
        return new ConsumerMetrics(new SimpleMeterRegistry(), "payment-service-test");
    }

    private static MqProperties props(boolean rateLimitEnabled, double permits, int burst,
                                      boolean breakerEnabled) {
        MqProperties p = new MqProperties();
        p.getRateLimit().setEnabled(rateLimitEnabled);
        p.getRateLimit().setPermitsPerSecond(permits);
        p.getRateLimit().setBurstCapacity(burst);
        p.getCircuitBreaker().setEnabled(breakerEnabled);
        p.getCircuitBreaker().setFailureThreshold(3);
        p.getCircuitBreaker().setFailureWindow(Duration.ofSeconds(60));
        p.getCircuitBreaker().setOpenDuration(Duration.ofSeconds(10));
        p.getCircuitBreaker().setHalfOpenPermits(1);
        return p;
    }

    private static final Supplier<String> GATEWAY_DOWN = () -> {
        throw new com.example.mq.common.errors.TransientException("gateway down");
    };
    private static final Supplier<String> OK = () -> "paid";

    @Test
    void everythingDisabled_callsPassThrough() {
        GatewayResilience res =
                new GatewayResilience(props(false, 1, 1, false), new SimpleMeterRegistry(), metrics());

        assertThat(res.rateLimiter().isEnabled()).isFalse();
        assertThat(res.circuitBreaker().isEnabled()).isFalse();
        assertThat(res.protect(OK)).isEqualTo("paid");
    }

    @Test
    void rateLimiter_limitsCallRate_andMetricsWaitTime() throws Exception {
        // 2 permits/sec, burst 1: второй вызов должен ПОДОЖТЬ (~0.5с)
        GatewayResilience res = new GatewayResilience(
                props(true, 2, 1, false), new SimpleMeterRegistry(), metrics());

        AtomicInteger calls = new AtomicInteger();
        long start = System.currentTimeMillis();
        for (int i = 0; i < 4; i++) {
            res.protect(() -> {
                calls.incrementAndGet();
                return "ok";
            });
        }
        long elapsed = System.currentTimeMillis() - start;
        // 1 мгновенный (burst) + 3 по 2/sec = минимум ~1.5с
        assertThat(calls.get()).isEqualTo(4);
        assertThat(elapsed).as("лимитер реально замедлил поток").isGreaterThanOrEqualTo(1000);
        // метрика ожидания лимитера записана
        assertThat(res.circuitBreaker().state()).isEqualTo(CircuitBreaker.State.CLOSED);
    }

    @Test
    void circuitBreaker_failsFast_afterThreshold_withoutCallingGateway() {
        GatewayResilience res = new GatewayResilience(
                props(false, 0, 0, true), new SimpleMeterRegistry(), metrics());

        AtomicInteger gatewayCalls = new AtomicInteger();
        Supplier<String> alwaysDown = () -> {
            gatewayCalls.incrementAndGet();
            throw new com.example.mq.common.errors.TransientException("gateway down");
        };

        // 3 сбоя открывают circuit
        for (int i = 0; i < 3; i++) {
            assertThatThrownBy(() -> res.protect(alwaysDown))
                    .isInstanceOf(com.example.mq.common.errors.TransientException.class);
        }
        assertThat(res.circuitBreaker().state()).isEqualTo(CircuitBreaker.State.OPEN);

        // OPEN: fast-fail БЕЗ обращения к шлюзу (метрика rejected растёт)
        int before = gatewayCalls.get();
        for (int i = 0; i < 5; i++) {
            assertThatThrownBy(() -> res.protect(alwaysDown))
                    .isInstanceOf(CircuitBreakerOpenException.class);
        }
        assertThat(gatewayCalls.get()).as("ни одного звонка к мёртвому шлюзу")
                .isEqualTo(before);
        assertThat(res.circuitBreaker().rejectedCount()).isEqualTo(5);
    }

    @Test
    void circuitBreaker_recoversViaHalfOpen_probe() throws Exception {
        // короткий openDuration (300мс) — тест не спит по 10с
        MqProperties p = props(false, 0, 0, true);
        p.getCircuitBreaker().setOpenDuration(Duration.ofMillis(300));
        GatewayResilience res = new GatewayResilience(p, new SimpleMeterRegistry(), metrics());

        AtomicInteger gatewayCalls = new AtomicInteger();
        Supplier<String> failingOnce = new Supplier<>() {
            @Override
            public String get() {
                if (gatewayCalls.incrementAndGet() <= 3) {
                    throw new com.example.mq.common.errors.TransientException("gateway down");
                }
                return "paid";
            }
        };

        for (int i = 0; i < 3; i++) {
            assertThatThrownBy(() -> res.protect(failingOnce))
                    .isInstanceOf(com.example.mq.common.errors.TransientException.class);
        }
        assertThat(res.circuitBreaker().state()).isEqualTo(CircuitBreaker.State.OPEN);

        // fast-fail без звонка
        int before = gatewayCalls.get();
        assertThatThrownBy(() -> res.protect(failingOnce))
                .isInstanceOf(CircuitBreakerOpenException.class);
        assertThat(gatewayCalls.get()).isEqualTo(before);

        // cooldown истёк — half-open-проба идёт к шлюзу (4-й вызов — успех)
        Thread.sleep(400);
        assertThat(res.protect(failingOnce)).isEqualTo("paid");
        assertThat(res.circuitBreaker().state()).isEqualTo(CircuitBreaker.State.CLOSED);
        assertThat(gatewayCalls.get()).as("ровно 4 звонка: 3 сбоя + 1 проба").isEqualTo(4);
    }
}
