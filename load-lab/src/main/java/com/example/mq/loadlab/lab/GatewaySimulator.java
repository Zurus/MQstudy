package com.example.mq.loadlab.lab;

import com.example.mq.common.resilience.CircuitBreaker;
import com.example.mq.common.resilience.RateLimiter;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * ЗАГЛУШКА (ветка learn, P5c): «платёжный шлюз» нагрузки вырезан —
 * вернётся в задаче 33 (resilience-составляющие — задача 32).
 *
 * <p>Эталон (тег reference/v1.0):
 * <pre>git show reference/v1.0:load-lab/src/main/java/com/example/mq/loadlab/lab/GatewaySimulator.java</pre>
 *
 * <p>Было в эталоне: один «платёж» — rate limit (token bucket) ->
 * circuit breaker (CLOSED/OPEN/HALF_OPEN) -> «железо» шлюза
 * (считает обращения, падает failFirstN раз, думает delayMs).
 * Всё считается атомарно (consumer'ов несколько потоков):
 * {@code calls} — реальных обращений к «железу» (fail-fast отказы
 * НЕ в {@code calls}), {@code failures} — упавших, {@code rejected} —
 * отклонений breaker'ом.
 *
 * <p>Заглушка сохраняет публичный API; {@link #call()} —
 * UnsupportedOperationException («задача 33»), счётчики — нулевые,
 * rateLimiter/breaker — DISABLED (реальные экземпляры собирает
 * студент из {@link LoadScenarioConfig.GatewayConfig} в задаче 33).
 */
public class GatewaySimulator {

    private final LoadScenarioConfig.GatewayConfig config;
    private final RateLimiter rateLimiter = RateLimiter.DISABLED;
    private final CircuitBreaker breaker = CircuitBreaker.DISABLED;

    private final AtomicInteger calls = new AtomicInteger();
    private final AtomicInteger failures = new AtomicInteger();
    private final AtomicLong acquireWaitMs = new AtomicLong();
    private final AtomicReference<CircuitBreaker.State> maxBreakerState =
            new AtomicReference<>(CircuitBreaker.State.CLOSED);

    public GatewaySimulator(LoadScenarioConfig cfg) {
        this.config = cfg.gateway();
        // заглушка: задача 32/33 — собрать RateLimiter (permits/burst из
        // GatewayConfig) и CircuitBreaker (threshold/openMs) при включённых
        // rateLimitPermits/breakerEnabled
    }

    /**
     * Один «платёж»: rate limit -> breaker -> шлюз.
     *
     * @return true — успех;
     * @throws com.example.mq.common.errors.TransientException шлюз упал
     *                                                         (или breaker
     *                                                         open — fail fast)
     */
    public boolean call() {
        // заглушка: задача 33 — rateLimiter.acquire() -> breaker.call(hardwareCall)
        throw new UnsupportedOperationException(
                "задача 33: обращение к «шлюзу» (rate limit -> circuit breaker -> "
                        + "hardware: failFirstN=" + config.failFirstN()
                        + ", delayMs=" + config.delayMs() + ")");
    }

    /** Реальных обращений к «железу» шлюза (fail-fast отказы не в calls). */
    public int calls() {
        return calls.get();
    }

    /** Сколько вызовов шлюза упало. */
    public int failures() {
        return failures.get();
    }

    /** Сколько мс consumer'ы суммарно ждали rate limiter. */
    public long acquireWaitMs() {
        return acquireWaitMs.get();
    }

    public CircuitBreaker.State breakerState() {
        return breaker.state();
    }

    /** Максимально «открытое» состояние breaker'а за всё время. */
    public CircuitBreaker.State maxBreakerState() {
        return maxBreakerState.get();
    }

    /** Сколько вызовов breaker отклонил fail-fast. */
    public long breakerRejected() {
        return breaker.rejectedCount();
    }

    public RateLimiter rateLimiter() {
        return rateLimiter;
    }
}
