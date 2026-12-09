package com.example.mq.common;

import com.example.mq.common.EventEnvelopeCodec.HasEventMeta;

import java.time.Instant;
import java.util.UUID;

/**
 * Контролируемый словарь причин отказа резерва (этап 12).
 *
 * <p>На проводе значение — обычный STRING (схема payload'а описывает его
 * через {@code enum}), а consumer читает его как String и реагирует
 * ГЕНЕРИЧНО (компенсация не зависит от конкретной причины). Поэтому
 * добавление НОВОГО значения — backward-совместимое изменение: старый
 * consumer его прочитает и корректно обработает, а JSON Schema новой
 * версии пропустит, старой — отклонит (SCHEMA_VIOLATION в DLT).
 *
 * <p>Правило проекта: consumer'ы НЕ делают строгий switch по этому
 * значению (иначе новое значение ломало бы их) — «незнание» нового
 * значения допустимо, падение — нет.
 */
public enum InventoryFailureReason {
    /** Товара нет на складе (историческое значение v1). */
    OUT_OF_STOCK,
    /** Этап 12: новое значение enum (v2) — товар ожидается поставкой. */
    BACKORDER;

    /** true, если значение из словаря (внешний текст — нет). */
    public static boolean isKnown(String value) {
        for (InventoryFailureReason r : values()) {
            if (r.name().equals(value)) {
                return true;
            }
        }
        return false;
    }
}
