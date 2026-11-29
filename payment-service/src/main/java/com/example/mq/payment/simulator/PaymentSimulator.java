package com.example.mq.payment.simulator;

import org.springframework.stereotype.Component;

import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Учебный «платёжный шлюз»: детерминированная симуляция сбоев.
 * Позволяет в тестах и в ручном демо заставить платёж упасть
 * без реального внешнего сервиса (аналог chaos-инженерии).
 *
 * Управляться через /internal/simulator/fail-all.
 */
@Component
public class PaymentSimulator {

    private final AtomicBoolean failAll = new AtomicBoolean(false);

    public boolean shouldFail() {
        return failAll.get();
    }

    public void failAll() {
        failAll.set(true);
    }

    public void reset() {
        failAll.set(false);
    }
}
