package com.example.mq.payment.simulator;

import com.example.mq.common.errors.NonRetryableException;
import com.example.mq.common.errors.TransientException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Учебный «платёжный шлюз»: детерминированная симуляция сбоев
 * (аналог chaos-инженерии) — три режима:
 *
 * <ul>
 *   <li>{@code gatewayDown} — шлюз ВРЕМЕННО недоступен → {@link TransientException}.
 *       Управляется через POST/DELETE /internal/simulator/fail-all;</li>
 *   <li>{@code declineAll} — шлюз ОТКЛОНЯЕТ платёж (insufficient funds) →
 *       {@link NonRetryableException}: повторять бессмысленно.
 *       Управляется через POST/DELETE /internal/simulator/decline-all;</li>
 *   <li><b>Этап 8E:</b> {@code gatewayDelayMs} — шлюз МЕДЛЕННЫЙ: каждый вызов
 *       занимает N миллисекунд. Управляется через
 *       POST/DELETE /internal/simulator/slowdown. Это учебный «медленный
 *       consumer»: обработка платежа занимает N мс, broker успевает
 *       накопить lag/глубину очереди, и видно, как система копит
 *       backlog и потом его сжигает (см. README «Этап 8E»).</li>
 * </ul>
 */
@Component
public class PaymentSimulator {

    private static final Logger log = LoggerFactory.getLogger(PaymentSimulator.class);

    /** Временный сбой: шлюз недоступен (retryable). */
    private final AtomicBoolean gatewayDown = new AtomicBoolean(false);

    /** Перманентное отклонение: повтор бесполезен (non-retryable). */
    private final AtomicBoolean declineAll = new AtomicBoolean(false);

    /**
     * Этап 8E: искусственная задержка шлюза, мс (0 — нет замедления).
     * Имитирует медлого внешнего сервиса: каждый вызов process() спит.
     */
    private final AtomicLong gatewayDelayMs = new AtomicLong(0);

    /**
     * Этап 14: защита шлюза (rate limiting + circuit breaker). Ставится
     * Spring'ом (setter injection) из контекста; в unit-тестах без
     * Spring — null, и protection выключен (чистое поведение этапа 3/8E).
     */
    private com.example.mq.payment.resilience.GatewayResilience resilience;

    /** Этап 14: защита шлюза (Spring вставляет бин GatewayResilience). */
    public void setResilience(com.example.mq.payment.resilience.GatewayResilience resilience) {
        this.resilience = resilience;
    }

    /**
     * Имитация вызова платёжного шлюза: либо ничего не бросает (успех),
     * либо бросает TransientException / NonRetryableException; при включённом
     * замедлении — ещё и «думает» gatewayDelayMs миллисекунд (Этап 8E).
     *
     * <p>Этап 14: сам «звонок шлюзу» (gatewayDown/declineAll) идёт через
     * {@link com.example.mq.payment.resilience.GatewayResilience}:
     * rate limiter ограничивает СКОРОСТЬ вызовов, circuit breaker
     * отказывает сразу, когда шлюз «лежит». Задержка (slowdown) — НЕ под
     * breaker'ом: медленный ответ — не сбой.
     */
    public void process() {
        long delay = gatewayDelayMs.get();
        if (delay > 0) {
            try {
                Thread.sleep(delay);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
        }
        if (resilience != null) {
            resilience.protect(() -> {
                gatewayCall();
                return null;
            });
        } else {
            gatewayCall();
        }
    }

    /** Сам «звонок шлюзу»: сбой (gatewayDown) или отклонение (declineAll). */
    private void gatewayCall() {
        if (gatewayDown.get()) {
            throw new TransientException("payment gateway is temporarily unavailable (simulated)");
        }
        if (declineAll.get()) {
            throw new NonRetryableException("payment declined by gateway: insufficient funds (simulated)");
        }
    }

    public void gatewayDown() {
        gatewayDown.set(true);
    }

    public void clearGatewayDown() {
        gatewayDown.set(false);
    }

    public void declineAll() {
        declineAll.set(true);
    }

    /** Состояние режима (для GET /internal/simulator/state). */
    public boolean isGatewayDown() {
        return gatewayDown.get();
    }

    /** Состояние режима (для GET /internal/simulator/state). */
    public boolean isDeclineAll() {
        return declineAll.get();
    }

    public void clearDeclineAll() {
        declineAll.set(false);
    }

    // ==================== Этап 8E: искусственное замедление ====================

    /** Включить замедление шлюза: N мс на каждый вызов (0 отключает). */
    public void slowDown(long delayMs) {
        long normalized = Math.max(0, delayMs);
        long prev = gatewayDelayMs.getAndSet(normalized);
        if (prev != normalized) {
            log.warn("Simulator: gateway delay {} -> {} ms (slow consumer mode)", prev, normalized);
        }
    }

    /** Отключить замедление. */
    public void clearSlowDown() {
        slowDown(0);
    }

    /** Текущая задержка шлюза, мс (для GET /internal/simulator/state). */
    public long gatewayDelayMs() {
        return gatewayDelayMs.get();
    }
}
