package com.example.mq.payment.resilience;

import com.example.mq.common.MqProperties;
import com.example.mq.common.metrics.ConsumerMetrics;
import com.example.mq.common.resilience.CircuitBreaker;
import com.example.mq.common.resilience.RateLimiter;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.stereotype.Component;

import java.util.function.Supplier;

/**
 * ЗАГЛУШКА (ветка learn, P5b): защита «платёжного шлюза» вырезана —
 * вернётся в задаче 32 (rate limiter + circuit breaker).
 *
 * <p>Эталон (тег reference/v1.0):
 * <pre>git show reference/v1.0:payment-service/src/main/java/com/example/mq/payment/resilience/GatewayResilience.java</pre>
 *
 * <p>Было в эталоне: {@code protect(call)} — последовательность
 * rate limit (token bucket, замедляет до permits-per-second) ->
 * circuit breaker (fast-fail при пороге сбоев,cooldown, half-open пробы)
 * -> вызов шлюза; метрики mq.consumer.rate-limit.wait /
 * mq.circuit-breaker.state / mq.circuit-breaker.rejected.
 *
 * <p>Заглушка: защита НЕ включается — шлюз вызывается напрямую
 * ({@link #protect(Supplier)} — pass-through), бёны rateLimiter/circuitBreaker
 * — DISABLED (SimulatorController /status работает: enabled=false,
 * state=CLOSED, rejected=0). Базовый поток «шлюз ok/decline» (этап 3)
 * не меняется — resilience в задаче 32 добавит ограничение скорости
 * и fail-fast при сбое.
 */
@Component
public class GatewayResilience {

    private final RateLimiter rateLimiter = RateLimiter.DISABLED;
    private final CircuitBreaker circuitBreaker = CircuitBreaker.DISABLED;
    private final String breakerName;

    public GatewayResilience(MqProperties props, MeterRegistry registry,
                             ConsumerMetrics consumerMetrics) {
        // заглушка: задача 32 — собрать лимитер из app.mq.rate-limit.*
        // и breaker из app.mq.circuit-breaker.* (по умолчанию выключены;
        // payment-service включает в Kafka-режиме)
        this.breakerName = props.getCircuitBreaker().getName();
    }

    /**
     * Выполнить вызов к шлюзу «под защитой».
     *
     * <p>Заглушка: защита вырезана (задача 32) — вызов идёт напрямую,
     * без лимитирования и fail-fast.
     */
    public <T> T protect(Supplier<T> call) {
        // заглушка: задача 32 — [rate limiter] -> [circuit breaker] -> шлюз
        return call.get();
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
