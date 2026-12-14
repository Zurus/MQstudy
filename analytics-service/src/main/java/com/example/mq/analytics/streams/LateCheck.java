package com.example.mq.analytics.streams;

/**
 * ЗАГЛУШКА (ветка learn, P5c): правило late-проверки вырезано —
 * вернётся в задаче 37 (watermark per product + grace).
 *
 * <p>Эталон (тег reference/v1.0):
 * <pre>git show reference/v1.0:analytics-service/src/main/java/com/example/mq/analytics/streams/LateCheck.java</pre>
 *
 * <p>Было в эталоне: статическое правило (вынесено из топологии,
 * чтобы юнит-тестить без Kafka).
 * {@code watermark} — max(eventTime) по событиям ТОГО ЖЕ товара
 * (состояние store orders-event-time / payments-event-time). Событие
 * опоздало, если даже с учётом grace оно «раньше» самого свежего:
 *
 * <pre>
 *   late = eventTime + grace &lt; watermark
 * </pre>
 *
 * <p>Замечания (эталон):
 * <ul>
 *   <li>Свежайшее событие (eventTime == watermark) всегда НЕ late:
 *       eventTime + grace &gt; watermark; граница — ровно grace.</li>
 *   <li>Grace — «бюджет опоздания»: события, пришедшие позже на &lt; grace,
 *       ещё считаются «своевременными».</li>
 *   <li>Если watermark ещё не установлен (null) — событие пропускаем:
 *       сравнивать не с чем.</li>
 * </ul>
 *
 * <p>Заглушка: {@link #isLate} — UnsupportedOperationException («задача 37»).
 */
public final class LateCheck {

    private LateCheck() {
    }

    /**
     * @param eventTimeMs время события (event time);
     * @param watermarkMs max eventTime по товару из store (null — ещё пусто);
     * @param graceMs     бюджет опоздания (мс);
     * @return true, если событие опоздало и не должно попадать в агрегаты.
     */
    public static boolean isLate(long eventTimeMs, Long watermarkMs, long graceMs) {
        // заглушка: задача 37 — сравнение eventTime + grace с watermark
        throw new UnsupportedOperationException(
                "задача 37: late-проверка (watermark per product + grace)");
    }
}
