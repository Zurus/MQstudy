package com.example.mq.payment.resilience;

import com.example.mq.common.MqProperties;
import com.example.mq.common.metrics.ConsumerMetrics;
import com.example.mq.common.resilience.CircuitBreaker;
import com.example.mq.common.resilience.RateLimiter;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.stereotype.Component;

import java.util.function.Supplier;

/**
 * Этап 14: защита «платёжного шлюза» (и любых зависимостей, которые
 * вызывает consumer) от перегрузки. Две независимые защиты,
 * последовательно:
 *
 * <pre>
 *   consumer-поток -> [rate limiter] -> [circuit breaker] -> шлюз
 *                       замедляет          отказывает сразу,
 *                       до лимита          когда шлюз «лежит»
 * </pre>
 *
 * <ul>
 *   <li><b>Rate limiter</b> (token bucket) — ограничение СКОРОСТИ: даже
 *       при бесконечном потоке событий шлюз получает не более
 *       permits-per-second. Избыток копируется в брокере (backpressure),
 *       а не превращается в перегрузку шлюза/БД.</li>
 *   <li><b>Circuit breaker</b> — ограничение ПОПЫТОК при сбое: после
 *       порога сбоев в пределах окна — OPEN: все вызовы fast-fail
 *       ({@link CircuitBreakerOpenException} — это TransientException,
 *       поэтому сообщение уйдёт в bounded retry consumer'а и повторная
 *       попытка ляжет после cooldown). Шлюз получает не «град retry»,
 *       а одну half-open-пробу.</li>
 * </ul>
 *
 * <p>Почему обе, а не одна: лимитер работает при НАГРУЗКЕ (шлюз жив,
 * но медленный), breaker — при СБОЕ (шлюз мёртв). Вместе это
 * «не давить живого» + «не добивать мёртвого».
 *
 * <p>Настройки — {@code app.mq.rate-limit.*} и {@code app.mq.circuit-breaker.*}
 * (по умолчанию выключены; payment-service включает в Kafka-режиме).
 * Метрики: {@code mq.consumer.rate-limit.wait} (сколько consumer ждал
 * лимит), {@code mq.circuit-breaker.state} (gauge) и
 * {@code mq.circuit-breaker.rejected} (counter fail-fast отказов).
 */
@Component
public class GatewayResilience {

    private final RateLimiter rateLimiter;
    private final CircuitBreaker circuitBreaker;
    private final ConsumerMetrics consumerMetrics;
    private final String breakerName;

    public GatewayResilience(MqProperties props, MeterRegistry registry,
                             ConsumerMetrics consumerMetrics) {
        MqProperties.RateLimit rl = props.getRateLimit();
        MqProperties.CircuitBreaker cb = props.getCircuitBreaker();

        this.rateLimiter = rl.isEnabled()
                ? new RateLimiter(rl.getPermitsPerSecond(), rl.getBurstCapacity())
                : RateLimiter.DISABLED;

        this.breakerName = cb.getName();
        this.circuitBreaker = cb.isEnabled()
                ? new CircuitBreaker(new CircuitBreaker.Config(
                        cb.getFailureThreshold(),
                        cb.getFailureWindow(),
                        cb.getOpenDuration(),
                        cb.getHalfOpenPermits(),
                        CircuitBreaker.Config.defaults().isFailure()),
                        System::currentTimeMillis,
                        registry,
                        cb.getName())
                : CircuitBreaker.DISABLED;
        this.consumerMetrics = consumerMetrics;
    }

    /**
     * Выполнить вызов к шлюзу под защитой: rate limit -> breaker.
     *
     * @throws CircuitBreakerOpenException breaker OPEN — вызов к шлюзу
     *                                     НЕ выполнялся (fail fast);
     *                                     это TransientException, значит
     *                                     pipeline повторит с backoff
     */
    public <T> T protect(Supplier<T> call) {
        long waited = rateLimiter.acquire();
        if (waited > 0) {
            consumerMetrics.recordRateLimitWait(waited);
        }
        // breaker сам пишет mq.circuit-breaker.rejected (source of truth)
        return circuitBreaker.call(call);
    }

    /** Для метрик/контроллера состояния/тестов. */
    public RateLimiter rateLimiter() {
        return rateLimiter;
    }

    /** Для метрик/контроллера состояния/тестов. */
    public CircuitBreaker circuitBreaker() {
        return circuitBreaker;
    }

    public String breakerName() {
        return breakerName;
    }
}
