package com.example.mq.payment.simulator;

import com.example.mq.common.errors.TransientException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Этап 6 (идемпотентность): инжектор сбоев обработки OrderCreated —
 * учебный инструмент (используется интеграционными тестами, армится через
 * REST {@code /internal/simulator/fault/{point}}).
 *
 * <p>Имитирует сбой процесса (крах) в одном из четырёх моментов ВНУТРИ
 * транзакции обработки события:
 * <ul>
 *   <li>{@code BEFORE_MARKER} — между получением события и сохранением
 *       маркера eventId;</li>
 *   <li>{@code AFTER_MARKER} — между сохранением маркера и бизнес-операцией
 *       (создание/обработка платёжа);</li>
 *   <li>этап 8 (saga): {@code REFUND_BEFORE_MARKER} / {@code REFUND_AFTER_MARKER} —
 *       то же самое, но для компенсирующей операции (OrderCancelled ->
 *       платёж REFUNDED). Сбой компенсации НЕ теряет её: маркер и refund
 *       в одной транзакции, redelivery повторяет с нуля.</li>
 *   <li>этап 13: {@code AFTER_PUBLISH} — краш ПОСЛЕ бизнес-операции (маркер +
 *       платёж закоммичены) и ПОСЛЕ публикации PaymentCompleted, но ДО
 *       коммита offset (ack). Redelivery доставляет OrderCreated ещё раз —
 *       идемпотентность по eventId гасит дубль: платёж один, маркер один,
 *       PaymentCompleted один (не опубликуется повторно — он уже в топике).</li>
 * </ul>
 *
 * <p>Сбой одноразовый (one-shot): срабатывает один раз и сам снимается —
 * следующая доставка (in-memory retry listener'а) проходит успешно, и тест
 * может показать: (1) событие не потеряно (переработано с нуля), (2)
 * некорректного состояния нет (маркер и бизнес-операция в одной транзакции —
 * откатились вместе).
 *
 * <p>Разница между «бросить исключение» и реальным крахом процесса
 * не влияет на аргумент об атомарности: в обоих случаях транзакция не
 * закоммичена — ничего не сохраняется.
 */
@Component
public class ConsumerFaultSimulator {

    public enum FaultPoint {
        /** Сбой между получением события и сохранением маркера. */
        BEFORE_MARKER,
        /** Сбой между сохранением маркера и бизнес-операцией. */
        AFTER_MARKER,
        /** Этап 8: сбой компенсации до маркера eventId. */
        REFUND_BEFORE_MARKER,
        /** Этап 8: сбой компенсации после маркера, до refund. */
        REFUND_AFTER_MARKER,
        /** Этап 13: краш после бизнес-коммита и публикации PaymentCompleted,
         *  до коммита offset (ack) — проверка: redelivery не создаёт дублей. */
        AFTER_PUBLISH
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
