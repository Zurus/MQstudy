package com.example.mq.common.resilience;

import java.util.function.LongSupplier;

/**
 * Этап 14: rate limiter «ведро с токенами» (token bucket) — ограничение
 * частоты вызовов к зависимому сервису (платёжный шлюз, БД, внешний API),
 * независимо от того, сколько consumer'ов и сообщений одновременно
 * пытают обработать.
 *
 * <p>Механика: в «ведре» не больше {@code burstCapacity} токенов;
 * токены наполняются со скоростью {@code permitsPerSecond}. Каждый вызов
 * требует 1 токен; если токенов нет — {@link #acquire()} блокирует поток
 * до появления токена (не бросает исключение: замедлить — лучше, чем
 * отказать).
 *
 * <p>Два параметра, два разных эффекта:
 * <ul>
 *   <li>{@code permitsPerSecond} — среднюю частоту (долдолгую нагрузку на
 *       зависимый сервис);</li>
 *   <li>{@code burstCapacity} — пиковый «выброс»: сколько вызовов подряд
 *       разрешено, когда ведро полно (например, после паузы). Бурст
 *       нужен, чтобы лимит не «рубил» нормальные пиковые волны; но и не
 *       должен быть равен concurrency × prefetch — иначе limiter не
 *       ограничивает ничего.</li>
 * </ul>
 *
 * <p>Почему именно на consumer'е (а не на producer'е): потребитель —
 * тот, кто вызывает зависимый сервис. Замедление consumer'а — это и есть
 * backpressure: сообщения копятся в брокере (dешёвое хранилище), а не
 * превращаются в перегрузку БД/шлюза (дорогие ресурсы).
 *
 * <p>Thread-safe: все consumer-потоки делят один экземпляр (лимит — на
 * сервис в целом, а не на поток). Часы инджектуются для детерминированных
 * unit-тестов (прод — {@code System.currentTimeMillis}).
 */
public class RateLimiter {

    /** Выключенный лимитер: acquire() не ждёт (тесты/режимы без лимита). */
    public static final RateLimiter DISABLED = new RateLimiter(0, 0, System::currentTimeMillis);

    private final double permitsPerSecond;
    private final double maxTokens;
    private final LongSupplier clockMillis;

    private double tokens;
    private long lastRefillMillis;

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
        this.clockMillis = clockMillis;
        this.tokens = this.maxTokens;
        this.lastRefillMillis = clockMillis.getAsLong();
    }

    public boolean isEnabled() {
        return permitsPerSecond > 0;
    }

    /**
     * Блокирующее получение 1 токена (после возврата — можно вызывать
     * зависимый сервис). Возвращает, сколько миллисекунд поток ждал —
     * для метрики «сколько времени consumer тратит на ожидание лимита».
     */
    public long acquire() {
        long waited = 0;
        while (!tryAcquire()) {
            long sleepMs = timeUntilNextTokenMillis();
            sleepMs = Math.min(Math.max(1, sleepMs), 250);
            try {
                Thread.sleep(sleepMs);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
            waited += sleepMs;
        }
        return waited;
    }

    /** Непрозрачный (неблокирующий) запрос токена. */
    public synchronized boolean tryAcquire() {
        if (!isEnabled()) {
            return true;
        }
        refill(clockMillis.getAsLong());
        if (tokens >= 1.0) {
            tokens -= 1.0;
            return true;
        }
        return false;
    }

    /** Сколько миллисекунд ждать до следующего токена (оценка). */
    public synchronized long timeUntilNextTokenMillis() {
        if (!isEnabled()) {
            return 0;
        }
        refill(clockMillis.getAsLong());
        double missing = 1.0 - tokens;
        return (long) Math.ceil(missing / permitsPerSecond * 1000.0);
    }

    /** Доступных токенов сейчас (для метрик/диагностики). */
    public synchronized double availableTokens() {
        refill(clockMillis.getAsLong());
        return tokens;
    }

    public double permitsPerSecond() {
        return permitsPerSecond;
    }

    public double burstCapacity() {
        return maxTokens;
    }

    private void refill(long nowMillis) {
        long elapsed = Math.max(0, nowMillis - lastRefillMillis);
        if (elapsed > 0) {
            tokens = Math.min(maxTokens, tokens + elapsed / 1000.0 * permitsPerSecond);
            lastRefillMillis = nowMillis;
        }
    }
}
