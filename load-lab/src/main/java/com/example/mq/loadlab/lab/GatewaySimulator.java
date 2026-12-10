package com.example.mq.loadlab.lab;

import com.example.mq.common.errors.TransientException;
import com.example.mq.common.resilience.CircuitBreaker;
import com.example.mq.common.resilience.RateLimiter;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Этап 14: «платёжный шлюз» — зависимость, которую вызывает каждый
 * обработанный consumer'ом заказ. Поведение настраивается сценарием:
 *
 * <ul>
 *   <li><b>delayMs</b> — шлюз «думает» (медленная зависимость);</li>
 *   <li><b>failFirstN</b> — первые N вызовов падают
 *       ({@link TransientException}), дальше шлюж здоров — детерминированный
 *       сбой для проверки circuit breaker'а;</li>
 *   <li><b>rate limiter</b> (если включён) — ограничивает частоту вызовов
 *       ДО шлюза; {@code acquireWaitMs} накапливает, сколько потоки ждали;</li>
 *   <li><b>circuit breaker</b> (если включён) — fail fast, когда шлюз «лежит».</li>
 * </ul>
 *
 * <p>Всё считается атомарно (consumer'ов несколько потоков):
 * {@code calls} — реальных обращений к «железу» шлюза (fail-fast отказы
 * НЕ в {@code calls}), {@code failures} — упавших, {@code rejected} —
 * отклонений breaker'ом.
 */
public class GatewaySimulator {

    private final LoadScenarioConfig.GatewayConfig config;
    private final RateLimiter rateLimiter;
    private final CircuitBreaker breaker;

    private final AtomicInteger calls = new AtomicInteger();
    private final AtomicInteger failures = new AtomicInteger();
    private final AtomicLong acquireWaitMs = new AtomicLong();
    private final AtomicReference<CircuitBreaker.State> maxBreakerState =
            new AtomicReference<>(CircuitBreaker.State.CLOSED);

    public GatewaySimulator(LoadScenarioConfig cfg) {
        this.config = cfg.gateway();
        this.rateLimiter = config.rateLimitPermits() > 0
                ? new RateLimiter(config.rateLimitPermits(), Math.max(1, config.rateLimitBurst()))
                : RateLimiter.DISABLED;
        this.breaker = config.breakerEnabled()
                ? new CircuitBreaker(new CircuitBreaker.Config(
                        config.breakerThreshold(),
                        Duration.ofSeconds(60),
                        Duration.ofMillis(config.breakerOpenMs()),
                        1,
                        CircuitBreaker.Config.defaults().isFailure()),
                        System::currentTimeMillis, null, cfg.name() + "-gateway")
                : CircuitBreaker.DISABLED;
    }

    /**
     * Один «платёж»: rate limit -> breaker -> шлюз.
     *
     * @return true — успех;
     * @throws TransientException шлюз упал (или breaker open — fail fast)
     */
    public boolean call() {
        long waited = rateLimiter.acquire();
        acquireWaitMs.addAndGet(waited);
        try {
            breaker.call(() -> {
                hardwareCall();
                return null;
            });
        } finally {
            // фиксируем состояние и при успехе, и при fail-fast (OPEN -> rejected)
            CircuitBreaker.State s = breaker.state();
            maxBreakerState.accumulateAndGet(s, (a, b) -> a.ordinal() >= b.ordinal() ? a : b);
        }
        return true;
    }

    /** Само «железо» шлюза: считает обращения, падает failFirstN раз, думает delayMs. */
    private void hardwareCall() {
        int callNumber = calls.incrementAndGet();
        if (callNumber <= config.failFirstN()) {
            failures.incrementAndGet();
            throw new TransientException("gateway down (simulated failure #" + callNumber + ")");
        }
        if (config.delayMs() > 0) {
            try {
                Thread.sleep(config.delayMs());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    public int calls() {
        return calls.get();
    }

    public int failures() {
        return failures.get();
    }

    public long acquireWaitMs() {
        return acquireWaitMs.get();
    }

    public CircuitBreaker.State breakerState() {
        return breaker.state();
    }

    public CircuitBreaker.State maxBreakerState() {
        return maxBreakerState.get();
    }

    public long breakerRejected() {
        return breaker.rejectedCount();
    }

    public RateLimiter rateLimiter() {
        return rateLimiter;
    }
}
