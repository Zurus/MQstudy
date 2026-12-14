package com.example.mq.common.resilience;

import java.util.function.LongSupplier;

/**
 * ЗАГЛУШКА (ветка learn, P5b): token-bucket rate limiter вырезан —
 * вернётся в задаче 32.
 *
 * <p>Эталон (тег reference/v1.0):
 * <pre>git show reference/v1.0:common/src/main/java/com/example/mq/common/resilience/RateLimiter.java</pre>
 *
 * <p>Было в эталоне: token bucket (permits-per-second + burst-емкость,
 * injectable clock для детерминированных unit-тестов): acquire() —
 * блокирующее ожидание токена (возвращает waited-мс), tryAcquire() —
 * неблокирующий запрос, timeUntilNextTokenMillis()/availableTokens() —
 * диагностика для метрик/контроллеров.
 *
 * <p>Заглушка сохраняет публичный API (GatewayResilience, SimulatorController
 * компилируются без изменений): {@link #isEnabled()} и getters — benign
 * значения, любое ожидание токена ({@link #acquire}, {@link #tryAcquire},
 * {@link #timeUntilNextTokenMillis}) бросает UnsupportedOperationException.
 */
public class RateLimiter {

    /** Выключенный лимитер (тесты/режимы без лимита). */
    public static final RateLimiter DISABLED = new RateLimiter(0, 0, System::currentTimeMillis);

    private final double permitsPerSecond;
    private final double maxTokens;

    /**
     * @param permitsPerSecond средняя частота (0 = выключен)
     * @param burstCapacity    максимум накопленных токенов (пиковый выброс)
     */
    public RateLimiter(double permitsPerSecond, int burstCapacity) {
        this(permitsPerSecond, burstCapacity, System::currentTimeMillis);
    }

    public RateLimiter(double permitsPerSecond, int burstCapacity, LongSupplier clockMillis) {
        this.permitsPerSecond = Math.max(0.0, permitsPerSecond);
        this.maxTokens = Math.max(1.0, burstCapacity);
    }

    public boolean isEnabled() {
        return permitsPerSecond > 0;
    }

    /**
     * Блокирующее получение 1 токена; возвращает waited-мс
     * (для метрики «сколько времени consumer тратит на ожидание лимита»).
     */
    public long acquire() {
        throw new UnsupportedOperationException(
                "задача 32: token bucket — блокирующее ожидание токена");
    }

    /** Непрозрачный (неблокирующий) запрос токена. */
    public synchronized boolean tryAcquire() {
        throw new UnsupportedOperationException(
                "задача 32: token bucket — запрос токена");
    }

    /** Сколько миллисекунд ждать до следующего токена (оценка). */
    public synchronized long timeUntilNextTokenMillis() {
        throw new UnsupportedOperationException(
                "задача 32: token bucket — оценка ожидания");
    }

    /** Доступных токенов сейчас (для метрик/диагностики). */
    public synchronized double availableTokens() {
        return 0.0;
    }

    public double permitsPerSecond() {
        return permitsPerSecond;
    }

    public double burstCapacity() {
        return maxTokens;
    }
}
