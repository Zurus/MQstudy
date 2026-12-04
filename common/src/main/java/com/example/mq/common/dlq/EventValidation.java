package com.example.mq.common.dlq;

import java.math.BigDecimal;

/**
 * Этап 8C: мелкие проверки событий ПЕРЕД бизнес-обработкой (в pipeline,
 * до вызова сервиса). Возвращают {@code null}, если поле в порядке, и
 * строку-описание нарушения, если нет — pipeline отправит запись в DLT
 * ({@link DlqReasons#SCHEMA_VIOLATION} / {@link DlqReasons#BUSINESS_RULE_VIOLATION})
 * вместо того, чтобы кормить сервис null'ами (NPE глубже в стеке — хуже и
 * для отладки, и для DLT: причина была бы «unexpected» вместо точной).
 *
 * <p>Схема-проверка — это контракт события (какие поля ОБЯЗАТЕЛЬНЫ),
 * бизнес-проверка — это допустимость значений (количество > 0, сумма >= 0).
 * «Бизнес-результат» вроде «товара нет на складе» проверками НЕ является —
 * это нормальная ветка (InventoryFailed, компенсация), а не poison.
 */
public final class EventValidation {

    /** Первый ненулевой результат (или null, если все проверки прошли). */
    public static String first(String... results) {
        for (String r : results) {
            if (r != null) {
                return r;
            }
        }
        return null;
    }

    /** Обязательное поле: null или пустая строка -> нарушение. */
    public static String required(String field, Object value) {
        if (value == null) {
            return "missing required field: " + field;
        }
        if (value instanceof String s && s.isBlank()) {
            return "blank required field: " + field;
        }
        return null;
    }

    /** Число: null допустимо (у события есть дефолт), но <= 0 — нарушение. */
    public static String positiveIfPresent(String field, Integer value) {
        if (value != null && value <= 0) {
            return "field " + field + " must be > 0 (got " + value + ")";
        }
        return null;
    }

    /** Деньги: null допустимо только если поле опциональное у события;
     *  отрицательная сумма — poison (никто не «оплачивает» минус). */
    public static String nonNegativeIfPresent(String field, BigDecimal value) {
        if (value != null && value.signum() < 0) {
            return "field " + field + " must be >= 0 (got " + value + ")";
        }
        return null;
    }

    private EventValidation() {
    }
}
