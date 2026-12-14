package com.example.mq.exactlyoncelab.lab;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * ЗАГЛУШКА (ветка learn, P5c): plain consumer-сценарии вырезаны —
 * вернутся в задаче 31.
 *
 * <p>Эталон (тег reference/v1.0):
 * <pre>git show reference/v1.0:exactly-once-lab/src/main/java/com/example/mq/exactlyoncelab/lab/PlainConsumerScenarios.java</pre>
 *
 * <p>Было в эталоне: три «ручных» delivery semantics. Каждый сценарий:
 * в топик записано {@code total} записей, consumer (ручной коммит,
 * auto.commit off) обрабатывает их, в момент {@code crashAt} происходит
 * «краш» ({@link CrashException} — см. его javadoc), consumer
 * «запускается заново» (новый инстанс с тем же group id — offsets
 * уже в брокере) и дочищает остаток.
 *
 * <pre>
 *  AT_MOST_ONCE      commit -> process
 *                    краш ПОСЛЕ commit, ДО process  => запись ПОТЕРЯНА
 *
 *  AT_LEAST_ONCE     process -> commit
 *                    краш ПОСЛЕ process, ДО commit  => запись ПОВТОРЕНА
 *                    (наивная обработка: эффект исполнен 2 раза)
 *
 *  EFFECTIVELY_ONCE  process -> commit + ИДЕМПОТЕНТНАЯ обработка (маркер)
 *                    краш ПОСЛЕ process, ДО commit  => доставка повторена,
 *                    но бизнес-эффект — один (дубль погашен)
 * </pre>
 *
 * <p>Заглушка сохраняет каркас ({@link Mode}, {@link Outcome});
 * любой вызов {@link #run} — UnsupportedOperationException («задача 31»).
 */
public final class PlainConsumerScenarios {

    private static final Logger log = LoggerFactory.getLogger(PlainConsumerScenarios.class);

    /** Как устроен цикл обработки. */
    public enum Mode {
        /** commit offset ДО обработки: потеря при краше. */
        AT_MOST_ONCE,
        /** process -> commit, обработка «наивная» (неидемпотентная): дубль эффектов. */
        AT_LEAST_ONCE,
        /** process -> commit, обработка идемпотентная (маркер eventId): эффектов ровно total. */
        EFFECTIVELY_ONCE
    }

    /**
     * @param total      сколько записей было опубликовано в топик;
     * @param delivered  сколько записей consumer получил суммарно (обе «жизни»);
     * @param effects    сколько раз исполнились бизнес-эффекты;
     * @param lost       записей, так и не обработанных (total - уникальных обработок);
     * @param duplicates повторные доставки (delivered - total).
     */
    public record Outcome(int total, int delivered, int effects, int lost, int duplicates) {
        @Override
        public String toString() {
            return String.format("total=%d delivered=%d effects=%d lost=%d duplicates=%d",
                    total, delivered, effects, lost, duplicates);
        }
    }

    /**
     * Публикует {@code total} записей в {@code topic} и прогоняет сценарий
     * с крашем на {@code crashAt}-й записи.
     */
    public Outcome run(String bootstrap, String topic, Mode mode, int total, int crashAt) throws Exception {
        // заглушка: produce + «первая жизнь» (до краша) + «вторая жизнь»
        // (новый consumer, тот же group id) — реализует студент в задаче 31
        log.warn("заглушка (ветка learn, P5c): plain consumer-сценарий {} — задача 31", mode);
        throw new UnsupportedOperationException(
                "задача 31: plain consumer-сценарий " + mode
                        + " (producer, ручной коммит, краш на " + crashAt + ", рестарт группы)");
    }
}
