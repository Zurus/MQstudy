package com.example.mq.common.resilience;

import com.example.mq.common.errors.NonRetryableException;
import com.example.mq.common.errors.TransientException;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Этап 14: unit-тесты CircuitBreaker. Часы инжектуются —
 * детерминированная проверка всего автомата состояний:
 * CLOSED -> OPEN -> HALF_OPEN -> CLOSED (и HALF_OPEN -> OPEN).
 */
class CircuitBreakerTest {

    /** Настройки: 3 сбоя за 60с открывают, OPEN 10с, 1 half-open-проба. */
    private static CircuitBreaker.Config config() {
        return new CircuitBreaker.Config(
                3, Duration.ofSeconds(60), Duration.ofSeconds(10), 1,
                CircuitBreaker.Config.defaults().isFailure());
    }

    private final AtomicLong clock = new AtomicLong(0);

    private CircuitBreaker breaker() {
        return new CircuitBreaker(config(), clock::get, null, "test");
    }

    private static final Supplier<String> FAILS = () -> {
        throw new TransientException("gateway down (simulated)");
    };
    private static final Supplier<String> SUCCEEDS = () -> "ok";

    /** Вызов, который падает: ожидаем TransientException (setup-фаза тестов). */
    private static void failingCall(CircuitBreaker cb) {
        assertThatThrownBy(() -> cb.call(FAILS)).isInstanceOf(TransientException.class);
    }

    @Test
    void disabled_breaker_passesThrough() {
        CircuitBreaker cb = CircuitBreaker.DISABLED;
        assertThat(cb.isEnabled()).isFalse();
        assertThat(cb.state()).isEqualTo(CircuitBreaker.State.CLOSED);
        assertThatThrownBy(() -> cb.call(FAILS)).isInstanceOf(TransientException.class);
    }

    @Test
    void closed_passesCallsThroughAndCountsSuccess() {
        CircuitBreaker cb = breaker();

        assertThat(cb.state()).isEqualTo(CircuitBreaker.State.CLOSED);
        assertThat(cb.call(SUCCEEDS)).isEqualTo("ok");
        assertThat(cb.state()).isEqualTo(CircuitBreaker.State.CLOSED);
    }

    @Test
    void closed_opensAfterFailureThreshold_withinWindow() {
        CircuitBreaker cb = breaker();

        failingCall(cb);
        assertThat(cb.state()).as("после 1 сбоя ещё закрыт").isEqualTo(CircuitBreaker.State.CLOSED);
        failingCall(cb);
        assertThat(cb.state()).as("после 2 сбоев ещё закрыт").isEqualTo(CircuitBreaker.State.CLOSED);
        // 3-й сбой (порог) — OPEN
        failingCall(cb);
        assertThat(cb.state()).isEqualTo(CircuitBreaker.State.OPEN);
    }

    @Test
    void open_fastFailsWithoutCallingDependency() {
        CircuitBreaker cb = breaker();
        for (int i = 0; i < 3; i++) {
            failingCall(cb);
        }
        assertThat(cb.state()).isEqualTo(CircuitBreaker.State.OPEN);

        AtomicInteger calls = new AtomicInteger();
        Supplier<String> counted = () -> {
            calls.incrementAndGet();
            return "ok";
        };
        // cooldown (10с) не истёк — fast-fail БЕЗ обращения к зависимости
        assertThatThrownBy(() -> cb.call(counted))
                .isInstanceOf(CircuitBreakerOpenException.class)
                .isInstanceOf(TransientException.class);
        assertThat(calls.get()).as("зависимость НЕ вызывалась").isZero();
        assertThat(cb.rejectedCount()).isEqualTo(1);
    }

    @Test
    void open_transitionsToHalfOpen_afterCooldown_andClosesOnSuccess() {
        CircuitBreaker cb = breaker();
        for (int i = 0; i < 3; i++) {
            failingCall(cb);
        }
        assertThat(cb.state()).isEqualTo(CircuitBreaker.State.OPEN);

        // cooldown истёк — HALF_OPEN
        clock.addAndGet(10_000);
        assertThat(cb.state()).isEqualTo(CircuitBreaker.State.HALF_OPEN);

        // half-open-проба успешна — снова CLOSED
        assertThat(cb.call(SUCCEEDS)).isEqualTo("ok");
        assertThat(cb.state()).isEqualTo(CircuitBreaker.State.CLOSED);
        assertThat(cb.call(SUCCEEDS)).isEqualTo("ok");
    }

    @Test
    void halfOpen_failedProbe_reopensCircuit() {
        CircuitBreaker cb = breaker();
        for (int i = 0; i < 3; i++) {
            failingCall(cb);
        }
        clock.addAndGet(10_000);
        assertThat(cb.state()).isEqualTo(CircuitBreaker.State.HALF_OPEN);

        // проба упала — снова OPEN
        failingCall(cb);
        assertThat(cb.state()).isEqualTo(CircuitBreaker.State.OPEN);

        // и снова cooldown -> half-open (автомат цикличен)
        clock.addAndGet(10_000);
        assertThat(cb.state()).isEqualTo(CircuitBreaker.State.HALF_OPEN);
    }

    @Test
    void halfOpen_busyProbeSlot_fastFails() throws Exception {
        CircuitBreaker cb = breaker();
        for (int i = 0; i < 3; i++) {
            failingCall(cb);
        }
        clock.addAndGet(10_000);
        assertThat(cb.state()).isEqualTo(CircuitBreaker.State.HALF_OPEN);

        // «проба в работе»: первый вызов занимает единственный half-open
        // слот и «зависает»; второй вызов должен fast-fail, а не ждать.
        java.util.concurrent.atomic.AtomicBoolean release =
                new java.util.concurrent.atomic.AtomicBoolean(false);
        Supplier<String> slowProbe = () -> {
            try {
                while (!release.get()) {
                    Thread.sleep(20);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return "ok";
        };
        Thread t = new Thread(() -> cb.call(slowProbe));
        t.start();
        // даём потоку занять half-open слот
        Thread.sleep(100);
        assertThat(cb.state()).isEqualTo(CircuitBreaker.State.HALF_OPEN);
        assertThatThrownBy(() -> cb.call(SUCCEEDS))
                .as("второй вызов во время пробы — fast-fail")
                .isInstanceOf(CircuitBreakerOpenException.class);
        release.set(true);
        t.join(2000);
        assertThat(cb.state()).as("успешная проба закрыла circuit")
                .isEqualTo(CircuitBreaker.State.CLOSED);
    }

    @Test
    void nonRetryableError_isNotCountedAsBreakerFailure() {
        CircuitBreaker cb = breaker();
        Supplier<String> declines = () -> {
            throw new NonRetryableException("payment declined (gateway ANSWERED)");
        };
        // отклонения платежа — шлюз ЖИВ, breaker не должен открываться
        for (int i = 0; i < 10; i++) {
            assertThatThrownBy(() -> cb.call(declines))
                    .isInstanceOf(NonRetryableException.class);
        }
        assertThat(cb.state()).as("отклонения не открывают circuit")
                .isEqualTo(CircuitBreaker.State.CLOSED);
    }

    @Test
    void failuresOutsideWindow_doNotOpen() {
        CircuitBreaker cb = new CircuitBreaker(
                new CircuitBreaker.Config(3, Duration.ofSeconds(2), Duration.ofSeconds(10), 1,
                        CircuitBreaker.Config.defaults().isFailure()),
                clock::get, null, "test");
        // 3 сбоя, но каждый дальше 2с-окна — накопления не происходит
        for (int i = 0; i < 3; i++) {
            failingCall(cb);
            clock.addAndGet(3_000);
        }
        assertThat(cb.state()).isEqualTo(CircuitBreaker.State.CLOSED);
    }

    @Test
    void metrics_stateGaugeAndRejectedCounter() {
        MeterRegistry registry = new SimpleMeterRegistry();
        CircuitBreaker cb = new CircuitBreaker(config(), clock::get, registry, "gw");

        for (int i = 0; i < 3; i++) {
            failingCall(cb);
        }
        assertThat(registry.get("mq.circuit-breaker.state")
                .tags("name", "gw").gauge().value())
                .as("OPEN = 1").isEqualTo(1.0);

        assertThatThrownBy(() -> cb.call(SUCCEEDS))
                .as("OPEN: fast-fail, не дошёл до зависимости")
                .isInstanceOf(CircuitBreakerOpenException.class);
        assertThat(registry.get("mq.circuit-breaker.rejected")
                .tags("name", "gw").counter().count())
                .isEqualTo(1.0);
    }
}
