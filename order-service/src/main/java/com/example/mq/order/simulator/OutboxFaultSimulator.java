package com.example.mq.order.simulator;

import com.example.mq.common.errors.TransientException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Этап 7 (transactional outbox): инжектор сбоев вокруг outbox —
 * учебный инструмент (интеграционные тесты, REST-хуки
 * {@code /internal/outbox/fault/{point}}, см. README «Этап 7»).
 *
 * <p>Точки сбоя:
 * <ul>
 *   <li>{@code AFTER_ORDER_SAVE} — краш ПОСЛЕ сохранения заказа, но ДО
 *       записи события в outbox (внутри бизнес-транзакции). Доказывает
 *       атомарность: транзакция откатывается — нет ни заказа, ни outbox-
 *       записи (двойной «разъезд» БД/событие невозможен);</li>
 *   <li>{@code AFTER_PUBLISH} — краш в relay ПОСЛЕ успешной публикации в
 *       Kafka, но ДО пометки записи PROCESSED. Запись остаётся PENDING —
 *       relay опубликует событие ВТОРОЙ раз (at-least-once!); дубль
 *       гасит идемпотентность consumer'а (этап 6, маркер eventId).</li>
 *   <li>Этап 13: {@code MID_TRANSACTION} — краш ВНУТРИ Kafka-транзакции
 *       transactional outbox (после первой записи, до commit). Вся
 *       транзакция откатывается (abort): ни одной записи группы нет в топике
 *       (для read_committed consumer'ов), relay повторит всю группу целиком.</li>
 * </ul>
 *
 * <p>Сбой одноразовый (one-shot): срабатывает один раз и сам снимается.
 */
@Component
public class OutboxFaultSimulator {

    public enum FaultPoint {
        /** Краш между сохранением заказа и записью события в outbox. */
        AFTER_ORDER_SAVE,
        /** Краш в relay между публикацией в Kafka и пометкой PROCESSED. */
        AFTER_PUBLISH,
        /** Этап 13: краш внутри Kafka-транзакции (abort всей группы записей). */
        MID_TRANSACTION
    }

    private static final Logger log = LoggerFactory.getLogger(OutboxFaultSimulator.class);

    /** Заряженные точки сбоя (one-shot: снимаются при срабатывании). */
    private final Set<FaultPoint> armed = ConcurrentHashMap.newKeySet();

    public void arm(FaultPoint point) {
        armed.add(point);
        log.warn("Simulated outbox fault armed: {} (one-shot)", point);
    }

    public void disarm(FaultPoint point) {
        armed.remove(point);
    }

    /** Если точка заряжена — бросает сбой и сам снимается. */
    public void trip(FaultPoint point) {
        if (armed.remove(point)) {
            log.error("Simulated outbox fault triggered at {} (one-shot, auto-disarmed)", point);
            throw new TransientException(
                    "simulated outbox failure at " + point + " (one-shot, auto-disarmed)");
        }
    }
}
