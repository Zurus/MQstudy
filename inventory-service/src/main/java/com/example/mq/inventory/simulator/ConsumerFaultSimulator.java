package com.example.mq.inventory.simulator;

import com.example.mq.common.errors.TransientException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Этап 8B (идемпотентность): инжектор сбоев обработки события — учебный
 * инструмент (интеграционные тесты, ручное демо через
 * {@code /internal/simulator/fault/{point}}). Аналог ConsumerFaultSimulator
 * из order/payment-сервисов (этап 6).
 *
 * <p>Имитирует сбой процесса (крах) в одном из двух моментов ВНУТРИ
 * транзакции обработки события:
 * <ul>
 *   <li>{@code BEFORE_MARKER} — между получением события и сохранением
 *       маркера eventId;</li>
 *   <li>{@code AFTER_MARKER} — между сохранением маркера и бизнес-операцией
 *       (записью reservations / движением остатка).</li>
 * </ul>
 *
 * <p>Сбой одноразовый (one-shot): срабатывает один раз и сам снимается.
 * Обе точки показывают одно и то же свойство: маркер и бизнес-операция —
 * в одной транзакции, поэтому сбой в любом окне между ними откатывает всё
 * (ни маркера, ни резерва не остаётся) — redelivery повторит обработку
 * с нуля, и идемпотентность не ломается.
 */
@Component
public class ConsumerFaultSimulator {

    public enum FaultPoint {
        /** Сбой между получением события и сохранением маркера. */
        BEFORE_MARKER,
        /** Сбой между сохранением маркера и бизнес-операцией. */
        AFTER_MARKER
    }

    private static final Logger log = LoggerFactory.getLogger(ConsumerFaultSimulator.class);

    /** Заряженные точки сбоя (one-shot: снимаются при срабатывании). */
    private final Set<FaultPoint> armed = ConcurrentHashMap.newKeySet();

    public void arm(FaultPoint point) {
        armed.add(point);
        log.warn("Simulated fault armed: {} (one-shot)", point);
    }

    public void disarm(FaultPoint point) {
        armed.remove(point);
    }

    /**
     * Если точка заряжена — бросает transient-сбой и сам снимается.
     * TransientException -> транзакция откатывается -> listener повторяет
     * доставку в памяти.
     */
    public void trip(FaultPoint point) {
        if (armed.remove(point)) {
            log.error("Simulated fault triggered at {}: transaction will be rolled back", point);
            throw new TransientException(
                    "simulated failure at " + point + " (one-shot, auto-disarmed)");
        }
    }
}
