package com.example.mq.common.resilience;

import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Этап 14: unit-тесты RateLimiter (token bucket). Часы инжектуются —
 * тесты детерминированы и не спят.
 */
class RateLimiterTest {

    /** Манипулируемый «часовой механизм» для детерминированных тестов. */
    private final AtomicLong clock = new AtomicLong(0);

    private RateLimiter limiter(double permitsPerSecond, int burst) {
        return new RateLimiter(permitsPerSecond, burst, clock::get);
    }

    @Test
    void disabled_limiter_neverBlocks_andReportsDisabled() {
        RateLimiter lim = RateLimiter.DISABLED;

        assertThat(lim.isEnabled()).isFalse();
        assertThat(lim.tryAcquire()).isTrue();
        assertThat(lim.tryAcquire()).isTrue();
        assertThat(lim.acquire()).isZero();
    }

    @Test
    void burst_allowsBurstCapacityCallsInstantly_thenBlocks() {
        RateLimiter lim = limiter(10, 5);

        // первое: ведро полное (5 токенов) — 5 вызовов подряд проходят
        for (int i = 0; i < 5; i++) {
            assertThat(lim.tryAcquire()).as("token #%d из burst", i + 1).isTrue();
        }
        // 6-й сразу же — токенов нет
        assertThat(lim.tryAcquire()).as("burst исчерпан").isFalse();
        assertThat(lim.availableTokens()).isLessThan(1.0);
    }

    @Test
    void refill_tokensGrowAtPermitsPerSecond() {
        RateLimiter lim = limiter(10, 5);
        // исчерпываем burst
        while (lim.tryAcquire()) {
            // drain
        }
        assertThat(lim.availableTokens()).isLessThan(1.0);

        // через 100 мс при 10 permits/sec накопится ~1 токен
        clock.addAndGet(100);
        assertThat(lim.tryAcquire()).as("после refill 100мс ~1 токен").isTrue();

        // сразу после — снова пусто
        assertThat(lim.tryAcquire()).isFalse();
    }

    @Test
    void refill_doesNotExceedBurstCapacity() {
        RateLimiter lim = limiter(10, 5);
        // долгое время без вызовов — токенов не может стать больше burst
        clock.addAndGet(10_000);
        assertThat(lim.availableTokens()).isEqualTo(5.0);
    }

    @Test
    void timeUntilNextToken_reflectsPermitsPerSecond() {
        RateLimiter lim = limiter(10, 1);
        assertThat(lim.tryAcquire()).isTrue();
        // 1 токен в 100 мс (10/sec) — ожидание ~100 мс
        assertThat(lim.timeUntilNextTokenMillis())
                .isGreaterThanOrEqualTo(90L).isLessThanOrEqualTo(110L);
    }

    @Test
    void acquire_isBlockingAndReturnsWait() {
        // реальные часы, 1 permit/сек, burst 1: первый вызов мгновенен
        // (ведро полное), второй должен подождать ~1с
        RateLimiter lim = new RateLimiter(1, 1);
        assertThat(lim.tryAcquire()).as("первый из burst — мгновенно").isTrue();
        long waited = lim.acquire(); // ждёт появления 2-го токена
        assertThat(waited).as("acquire реально ждал токен").isGreaterThan(0);
        // токен уже потреблён acquire() — следующий tryAcquire не пройдёт
        assertThat(lim.tryAcquire()).as("токен потреблён acquire()").isFalse();
    }
}
