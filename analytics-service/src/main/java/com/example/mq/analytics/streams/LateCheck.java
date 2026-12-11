package com.example.mq.analytics.streams;

/**
 * Правило late-проверки (этап 16) — вынесено в статический класс, чтобы
 * его можно было юнит-тестить без Kafka.
 *
 * <p>{@code watermark} — max(eventTime) по событиям ТОГО ЖЕ товара
 * (состояние store orders-event-time / payments-event-time). Событие
 * опоздало, если даже с учётом grace оно «раньше» самого свежего:
 *
 * <pre>
 *   late = eventTime + grace < watermark
 * </pre>
 *
 * <p>Замечания:
 * <ul>
 *   <li>Свежайшее событие (eventTime == watermark) всегда НЕ late:
 *       eventTime + grace &gt; watermark; граница — ровно grace.</li>
 *   <li>Grace — «бюджет опоздания»: события, пришедшие позже на &lt; grace,
 *       ещё считаются «своевременными» (в реальных системах grace выбирают
 *       из допускаемой ошибки статистики, см. README 16.5).</li>
 *   <li>Если watermark ещё не установлен (null) — событие пропускаем:
 *       сравнивать не с чем.</li>
 * </ul>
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
        if (watermarkMs == null) {
            return false;
        }
        return eventTimeMs + graceMs < watermarkMs;
    }
}
