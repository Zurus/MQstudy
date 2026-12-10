package com.example.mq.common.resilience;

import com.example.mq.common.errors.TransientException;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tags;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.function.LongSupplier;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Этап 14: circuit breaker (предохранитель) вокруг вызовов зависимого
 * сервиса (платёжный шлюз). Задача — не «починить» сервис, а
 * <b>перестать давить на него, когда он уже лежит</b>, и быстро
 * вернуть нагрузку, когда он оживёт.
 *
 * <p>Три состояния:
 * <pre>
 *                 N неудач в пределах failureWindow
 *   CLOSED -------------------------------> OPEN
 *     ^                                        |
 *     |  half-open probe: успех                | прошло openDuration
 *     |                                        v
 *     +--------------- HALF_OPEN <-------------+
 *                     |  \
 *                     |   \ probe: неудача
 *                     +----> (сразу снова OPEN)
 * </pre>
 *
 * <ul>
 *   <li><b>CLOSED</b> — нормальный режим: каждый вызов идёт к сервису.
 *       Сбои (по {@code isFailure}) накапливаются в скользящем окне
 *       {@code failureWindow}: {@code failureThreshold} и более —
 *       переход в OPEN.</li>
 *   <li><b>OPEN</b> — сервис «лежит»: вызовы НЕ идут к нему, сразу
 *       {@link CircuitBreakerOpenException} (fail fast, счётчик
 *       rejected). После {@code openDuration} — HALF_OPEN.</li>
 *   <li><b>HALF_OPEN</b> — «сервис, ты жив?»: пропускать не всё
 *       потоке, а только {@code halfOpenPermits} проб одновременно.
 *       Успех пробы — CLOSED (нагрузка возвращается), неудача —
 *       снова OPEN (не давим).</li>
 * </ul>
 *
 * <p>Связка с retry (этапы 3/8C/8E): bounded retry consumer'а
 * повторяет сообщение с backoff 1s/2s/4s. Без breaker каждый retry —
 * это ещё один запрос к мёртвому шлюзу (retry-шторм: N сообщений ×
 * 3 retry × backoff — нагрузка на умирающий сервис в самый плохой
 * момент). С breaker: после {@code failureThreshold} неудач все
 * следующие запросы fast-fail БЕЗ обращения к шлюзу, retry consumer'а
 * спит по backoff, и первая попытка после {@code openDuration} —
 * единственный half-open probe. Шлюз получает не «град попыток», а
 * «одну пробу, и если не справился — паузу».
 *
 * <p>Важно: breaker считает СВОИ неудачи ({@code isFailure}), а не
 * любые исключения. Отклонение платежа (NonRetryableException) — НЕ
 * сбой шлюза (шлюз ответил нормально), breaker его не считает.
 *
 * <p>Thread-safe; часы инджектуются для детерминированных unit-тестов.
 * Опционально пишет метрики (registry != null):
 * <ul>
 *   <li>{@code mq.circuit-breaker.state} (gauge): CLOSED=0, OPEN=1, HALF_OPEN=2;</li>
 *   <li>{@code mq.circuit-breaker.rejected} (counter) — fail-fast отказов
 *       (вызовы, не дошедшие до сервиса).</li>
 * </ul>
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
                                && !(t instanceof com.example.mq.common.errors.NonRetryableException)));
        }
    }

    private final Config config;
    private final LongSupplier clockMillis;
    private final MeterRegistry registry;
    private final String name;
    private final boolean enabled;

    private final AtomicReference<State> state = new AtomicReference<>(State.CLOSED);
    /** Мгновения неудач в пределах failureWindow (CLOSED-состояние). */
    private final Deque<Long> failureTimes = new ArrayDeque<>();
    /** Открыт в момент (для OPEN -> HALF_OPEN по elapsed openDuration). */
    private volatile long openedAtMillis;
    /** Одновременно идущие half-open пробы. */
    private final AtomicInteger halfOpenProbes = new AtomicInteger(0);
    private final AtomicLong rejected = new AtomicLong(0);
    /** Этап 14: fail-fast отказы (для метрик; null, если registry не дан). */
    private final Counter rejectedMeter;

    public CircuitBreaker(Config config, LongSupplier clockMillis,
                          MeterRegistry registry, String name) {
        this(config, clockMillis, registry, name, true);
    }

    private CircuitBreaker(Config config, LongSupplier clockMillis,
                           MeterRegistry registry, String name, boolean enabled) {
        this.config = config;
        this.enabled = enabled;
        this.clockMillis = clockMillis;
        this.registry = registry;
        this.name = name;
        this.rejectedMeter = registry != null
                ? Counter.builder("mq.circuit-breaker.rejected")
                        .tags(Tags.of("name", name))
                        .description("Calls fast-failed by the circuit breaker (dependency protected)")
                        .register(registry)
                : null;
        if (registry != null) {
            Gauge.builder("mq.circuit-breaker.state",
                    () -> state.get().ordinal())
                    .tags(Tags.of("name", name))
                    .description("Circuit breaker state: CLOSED=0, OPEN=1, HALF_OPEN=2")
                    .register(registry);
        }
    }

    public CircuitBreaker(Config config) {
        this(config, System::currentTimeMillis, null, "unnamed");
    }

    public boolean isEnabled() {
        return enabled;
    }

    /** Текущее состояние (для метрик/контроллеров/тестов). */
    public State state() {
        State s = state.get();
        if (s == State.OPEN && clockMillis.getAsLong() - openedAtMillis
                >= config.openDuration().toMillis()) {
            toHalfOpen();
            return State.HALF_OPEN;
        }
        return s;
    }

    /** Сколько вызовов было отклонено fail-fast (не дошли до сервиса). */
    public long rejectedCount() {
        return rejected.get();
    }

    private void incrementRejected() {
        rejected.incrementAndGet();
        if (rejectedMeter != null) {
            rejectedMeter.increment();
        }
    }

    /**
     * Выполнить вызов под защитой breaker'а.
     *
     * @return результат вызова
     * @throws CircuitBreakerOpenException breaker OPEN (или HALF_OPEN без
     *                                     свободной пробы) — вызов к
     *                                     сервису НЕ выполнялся;
     * @throws Exception любой исключение самого вызова (переходится;
     *                   сбой по isFailure — учитывается в счётчике/пробах)
     */
    public <T> T call(Supplier<T> action) {
        if (!enabled) {
            return action.get();
        }
        switch (state()) {
            case OPEN -> {
                // state() сам перевёл в HALF_OPEN, если cooldown истёк;
                // дошли сюда — cooldown ещё не истёк
                incrementRejected();
                throw new CircuitBreakerOpenException(
                        "circuit breaker '" + name + "' is OPEN — call fast-failed "
                                + "(dependency protected, no call made)");
            }
            case HALF_OPEN -> {
                if (halfOpenPermitsExhausted()) {
                    incrementRejected();
                    throw new CircuitBreakerOpenException(
                            "circuit breaker '" + name + "' is HALF_OPEN — probe slots busy");
                }
            }
            case CLOSED -> {
                // обычный вызов
            }
        }
        try {
            T result = action.get();
            onSuccess();
            return result;
        } catch (Throwable t) {
            if (config.isFailure().test(t)) {
                onFailure(t);
            }
            throw t;
        }
    }

    // ============================ state machine ============================

    private boolean halfOpenPermitsExhausted() {
        int current = halfOpenProbes.get();
        while (current < config.halfOpenPermits()) {
            if (halfOpenProbes.compareAndSet(current, current + 1)) {
                return false;
            }
            current = halfOpenProbes.get();
        }
        return true;
    }

    private void onSuccess() {
        State s = state.get();
        if (s == State.HALF_OPEN) {
            halfOpenProbes.decrementAndGet();
            if (halfOpenProbes.get() <= 0) {
                toClosed("half-open probe succeeded — circuit closed again");
            }
        }
    }

    private void onFailure(Throwable t) {
        State s = state.get();
        if (s == State.HALF_OPEN) {
            halfOpenProbes.decrementAndGet();
            open("half-open probe failed (" + t.getMessage() + ") — back to OPEN");
            return;
        }
        // CLOSED: накапливаем сбой в окне
        long now = clockMillis.getAsLong();
        synchronized (failureTimes) {
            failureTimes.addLast(now);
            long windowStart = now - config.failureWindow().toMillis();
            while (!failureTimes.isEmpty() && failureTimes.peekFirst() < windowStart) {
                failureTimes.pollFirst();
            }
            if (failureTimes.size() >= config.failureThreshold()) {
                failureTimes.clear();
                open(config.failureThreshold() + " failures within "
                        + config.failureWindow() + " — circuit opened");
            }
        }
    }

    private void open(String reason) {
        openedAtMillis = clockMillis.getAsLong();
        state.set(State.OPEN);
    }

    private void toHalfOpen() {
        if (state.compareAndSet(State.OPEN, State.HALF_OPEN)) {
            halfOpenProbes.set(0);
        }
    }

    private void toClosed(String reason) {
        state.set(State.CLOSED);
        synchronized (failureTimes) {
            failureTimes.clear();
        }
    }
}
