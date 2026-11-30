package com.example.mq.payment.simulator;

import com.example.mq.common.errors.NonRetryableException;
import com.example.mq.common.errors.TransientException;
import org.springframework.stereotype.Component;

import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Учебный «платёжный шлюз»: детерминированная симуляция сбоев
 * (аналог chaos-инженерии) — два режима (этап 3):
 *
 * <ul>
 *   <li>{@code gatewayDown} — шлюз ВРЕМЕННО недоступен → {@link TransientException}.
 *       Управляется через POST/DELETE /internal/simulator/fail-all;</li>
 *   <li>{@code declineAll} — шлюз ОТКЛОНЯЕТ платёж (insufficient funds) →
 *       {@link NonRetryableException}: повторять бессмысленно.
 *       Управляется через POST/DELETE /internal/simulator/decline-all.</li>
 * </ul>
 */
@Component
public class PaymentSimulator {

    /** Временный сбой: шлюз недоступен (retryable). */
    private final AtomicBoolean gatewayDown = new AtomicBoolean(false);

    /** Перманентное отклонение: повтор бесполезен (non-retryable). */
    private final AtomicBoolean declineAll = new AtomicBoolean(false);

    /**
     * Имитация вызова платёжного шлюза: либо ничего не бросает (успех),
     * либо бросает TransientException / NonRetryableException.
     */
    public void process() {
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

    public void clearDeclineAll() {
        declineAll.set(false);
    }
}
