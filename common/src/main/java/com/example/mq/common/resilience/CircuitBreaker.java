package com.example.mq.common.resilience;

import com.example.mq.common.errors.NonRetryableException;
import com.example.mq.common.errors.TransientException;
import io.micrometer.core.instrument.MeterRegistry;

import java.time.Duration;
import java.util.function.LongSupplier;
import java.util.function.Predicate;
import java.util.function.Supplier;

/**
 * ЗАГЛУШКА (ветка learn, P5b): circuit breaker вырезан — вернётся в задаче 32.
 *
 * <p>Эталон (тег reference/v1.0):
 * <pre>git show reference/v1.0:common/src/main/java/com/example/mq/common/resilience/CircuitBreaker.java</pre>
 *
 * <p>Было в эталоне: автомат CLOSED -> OPEN -> HALF_OPEN (failureThreshold
 * сбоев в failureWindow -> OPEN; cooldown openDuration -> HALF_OPEN;
 * halfOpenPermits проб, успех -> CLOSED). OPEN — fail-fast
 * {@link CircuitBreakerOpenException} (TransientException — bounded retry
 * повторит после cooldown). Метрики mq.circuit-breaker.state / rejected.
 * {@link Config} — конфигурация (пороги, окна, predicate «что сбой»).
 *
 * <p>Заглушка сохраняет публичный API ({@link Config} + {@code defaults()} —
 * контракт задачи 32, GatewayResilience/SimulatorController компилируются
 * без изменений): {@link #state()} — CLOSED, {@link #rejectedCount()} — 0,
 * {@link #call(Supplier)} бросает UnsupportedOperationException.
 */
public class CircuitBreaker {

    public enum State { CLOSED, OPEN, HALF_OPEN }

    public static final CircuitBreaker DISABLED = new CircuitBreaker(
            Config.defaults(), System::currentTimeMillis, null, "disabled", false);

    /** Конфигурация: пороги, окна, пробы half-open, что считать сбоем. */
    public record Config(
            int failureThreshold,
            Duration failureWindow,
            Duration openDuration,
            int halfOpenPermits,
            Predicate<Throwable> isFailure) {

        /** Разумные дефолты (конкретные значения сервисов — в application.yml).
         *
         * <p>Важно: отклонение платежа (NonRetryableException) — НЕ сбой
         * шлюза (шлюз ответил нормально), breaker его не считает.
         */
        public static Config defaults() {
            return new Config(5, Duration.ofSeconds(10), Duration.ofSeconds(10), 1,
                    t -> t instanceof TransientException
                            || t instanceof CircuitBreakerOpenException
                            || (t instanceof RuntimeException
                                && !(t instanceof NonRetryableException)));
        }
    }

    private final boolean enabled;

    public CircuitBreaker(Config config, LongSupplier clockMillis,
                          MeterRegistry registry, String name) {
        this(config, clockMillis, registry, name, true);
    }

    private CircuitBreaker(Config config, LongSupplier clockMillis,
                           MeterRegistry registry, String name, boolean enabled) {
        this.enabled = enabled;
    }

    public CircuitBreaker(Config config) {
        this(config, System::currentTimeMillis, null, "unnamed");
    }

    public boolean isEnabled() {
        return enabled;
    }

    /** Текущее состояние (для метрик/контроллеров/тестов). */
    public State state() {
        return State.CLOSED;
    }

    /** Сколько вызовов было отклонено fail-fast (не дошли до сервиса). */
    public long rejectedCount() {
        return 0;
    }

    /**
     * Выполнить вызов под защитой breaker'а.
     *
     * @throws CircuitBreakerOpenException breaker OPEN (или HALF_OPEN без
     *                                     свободной пробы) — вызов к
     *                                     сервису НЕ выполнялся
     */
    public <T> T call(Supplier<T> action) {
        throw new UnsupportedOperationException(
                "задача 32: circuit breaker (CLOSED/OPEN/HALF_OPEN, fail-fast)");
    }
}
