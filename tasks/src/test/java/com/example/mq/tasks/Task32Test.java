package com.example.mq.tasks;

import com.example.mq.common.errors.NonRetryableException;
import com.example.mq.common.errors.TransientException;
import com.example.mq.common.resilience.CircuitBreaker;
import com.example.mq.common.resilience.CircuitBreakerOpenException;
import com.example.mq.common.resilience.RateLimiter;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Задача 32: Rate Limiter + Circuit Breaker (docs/learning-map.md, P11).
 *
 * <p>UNIT-тесты (без Docker), injectable clock — детерминированные:
 * <ul>
 *   <li><b>RateLimiter</b> (token bucket, permits/sec + burst):
 *       burst проходит мгновенно, потом — refill по частоте
 *       (100 мс при 10/s = 1 токен), потолок = burstCapacity;</li>
 *   <li><b>CircuitBreaker</b> (CLOSED/OPEN/HALF_OPEN): failureThreshold
 *       сбоев в окне -> OPEN (fail-fast, 0 вызовов к зависимости,
 *       CircuitBreakerOpenException); cooldown -> HALF_OPEN (1 проба);
 *       успех пробы -> CLOSED; сбой пробы -> OPEN;
 *       NonRetryableException НЕ открывает breaker («плохой запрос»,
 *       а не «шлюз лежит»).</li>
 * </ul>
 *
 * <p>Эталонные unit-тесты (поведение, не код):
 * <pre>
 * git show reference/v1.0:common/src/test/java/com/example/mq/common/resilience/RateLimiterTest.java
 * git show reference/v1.0:common/src/test/java/com/example/mq/common/resilience/CircuitBreakerTest.java
 * </pre>
 */
@Disabled("Задача 32 Rate Limiter + Circuit Breaker: включите после выполнения (снять @Disabled — см. docs/learning-prompts.md)")
@Tag("task32")
class Task32Test {

    /** Манипулируемые «часы» — время в тестах задаём извне. */
    private final AtomicLong clock = new AtomicLong(0);

    // ============================ RateLimiter ============================

    private RateLimiter limiter(double permitsPerSecond, int burst) {
        return new RateLimiter(permitsPerSecond, burst, clock::get);
    }

    @Test
    void disabled_limiter_neverBlocks_andReportsDisabled() {
        RateLimiter lim = RateLimiter.DISABLED;

        assertThat(lim.isEnabled()).isFalse();
        assertThat(lim.tryAcquire()).as("disabled: токен всегда есть").isTrue();
        assertThat(lim.acquire()).as("disabled: без ожидания").isZero();
    }

    @Test
    void burst_allowsBurstCapacityCallsInstantly_thenBlocks() {
        RateLimiter lim = limiter(10, 5);

        for (int i = 0; i < 5; i++) {
            assertThat(lim.tryAcquire()).as("token #%d из burst", i + 1).isTrue();
        }
        assertThat(lim.tryAcquire()).as("burst исчерпан — токена нет").isFalse();
        assertThat(lim.availableTokens()).isLessThan(1.0);
    }

    @Test
    void refill_tokensGrowAtPermitsPerSecond() {
        RateLimiter lim = limiter(10, 5);
        while (lim.tryAcquire()) {
            // исчерпаем burst
        }
        assertThat(lim.availableTokens()).isLessThan(1.0);

        // 100 мс при 10 permits/sec — накопится ~1 токен
        clock.addAndGet(100);
        assertThat(lim.tryAcquire()).as("после refill 100 мс ~1 токен").isTrue();
        assertThat(lim.tryAcquire()).as("сразу после — снова пусто").isFalse();
    }

    @Test
    void refill_doesNotExceedBurstCapacity() {
        RateLimiter lim = limiter(10, 5);
        // долгое время без вызовов — токенов не станет больше burst
        clock.addAndGet(10_000);
        assertThat(lim.availableTokens()).isEqualTo(5.0);
    }

    @Test
    void timeUntilNextToken_reflectsPermitsPerSecond() {
        RateLimiter lim = limiter(10, 1);
        assertThat(lim.tryAcquire()).isTrue();
        // 10 permits/sec — следующий токен через ~100 мс
        assertThat(lim.timeUntilNextTokenMillis())
                .as("оценка ожидания токена ~100 мс (10/s)").isBetween(90L, 110L);
    }

    @Test
    void acquire_isBlockingAndReturnsWait() {
        // реальные часы: 1 permit/сек, burst 1 — второй вызов ждёт ~1 с
        RateLimiter lim = new RateLimiter(1, 1);
        assertThat(lim.tryAcquire()).as("первый из burst — мгновенно").isTrue();
        long waited = lim.acquire();
        assertThat(waited).as("acquire реально ждал токен").isGreaterThan(0);
        assertThat(lim.tryAcquire()).as("токен потреблён acquire()").isFalse();
    }

    // ============================ CircuitBreaker ============================

    /** Настройки: 3 сбоя за 60 с открывают, OPEN 10 с, 1 half-open-проба. */
    private CircuitBreaker.Config config() {
        return new CircuitBreaker.Config(
                3, Duration.ofSeconds(60), Duration.ofSeconds(10), 1,
                CircuitBreaker.Config.defaults().isFailure());
    }

    private CircuitBreaker breaker() {
        return new CircuitBreaker(config(), clock::get, null, "test");
    }

    private static final Supplier<String> FAILS = () -> {
        throw new TransientException("gateway down (simulated)");
    };
    private static final Supplier<String> SUCCEEDS = () -> "ok";

    private static void failingCall(CircuitBreaker cb) {
        assertThatThrownBy(() -> cb.call(FAILS)).isInstanceOf(TransientException.class);
    }

    @Test
    void disabled_breaker_passesThrough() {
        CircuitBreaker cb = CircuitBreaker.DISABLED;
        assertThat(cb.isEnabled()).isFalse();
        assertThat(cb.state()).isEqualTo(CircuitBreaker.State.CLOSED);
        assertThatThrownBy(() -> cb.call(FAILS))
                .as("disabled: сбой зависимости пробрасывается как есть")
                .isInstanceOf(TransientException.class);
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
        failingCall(cb);
        assertThat(cb.state()).as("3-й сбой (порог) — OPEN").isEqualTo(CircuitBreaker.State.OPEN);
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
        // cooldown (10 с) не истёк — fast-fail БЕЗ обращения к зависимости
        assertThatThrownBy(() -> cb.call(counted))
                .isInstanceOf(CircuitBreakerOpenException.class)
                .isInstanceOf(TransientException.class);
        assertThat(calls.get()).as("зависимость НЕ вызывалась (0 вызовов при OPEN)").isZero();
        assertThat(cb.rejectedCount()).isEqualTo(1);
    }

    @Test
    void open_transitionsToHalfOpen_afterCooldown_andClosesOnSuccess() {
        CircuitBreaker cb = breaker();
        for (int i = 0; i < 3; i++) {
            failingCall(cb);
        }
        assertThat(cb.state()).isEqualTo(CircuitBreaker.State.OPEN);

        clock.addAndGet(10_000);
        assertThat(cb.state()).as("cooldown истёк — HALF_OPEN").isEqualTo(CircuitBreaker.State.HALF_OPEN);

        assertThat(cb.call(SUCCEEDS)).as("проба успешна").isEqualTo("ok");
        assertThat(cb.state()).as("успех пробы — снова CLOSED").isEqualTo(CircuitBreaker.State.CLOSED);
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

        failingCall(cb);
        assertThat(cb.state()).as("проба упала — снова OPEN").isEqualTo(CircuitBreaker.State.OPEN);

        clock.addAndGet(10_000);
        assertThat(cb.state()).as("автомат цикличен: снова HALF_OPEN")
                .isEqualTo(CircuitBreaker.State.HALF_OPEN);
    }

    @Test
    void nonRetryableException_doesNotOpenCircuit() {
        CircuitBreaker cb = breaker();
        Supplier<String> declined = () -> {
            throw new NonRetryableException("payment declined (business)");
        };

        // отклонение платежа — НЕ сбой шлюза: breaker не открывает
        for (int i = 0; i < 5; i++) {
            assertThatThrownBy(() -> cb.call(declined))
                    .isInstanceOf(NonRetryableException.class);
        }
        assertThat(cb.state())
                .as("NonRetryableException не считается сбоем — breaker остаётся CLOSED")
                .isEqualTo(CircuitBreaker.State.CLOSED);
        assertThat(cb.rejectedCount()).isZero();
        assertThat(cb.call(SUCCEEDS)).isEqualTo("ok");
    }
}
