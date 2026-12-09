package com.example.mq.common.contract;

/**
 * Одно изменение между двумя версиями схемы (этап 12).
 *
 * @param code     код изменения: TYPE_CHANGED, FIELD_REMOVED, REQUIRED_ADDED,
 *                 ENUM_VALUE_REMOVED, ENUM_VALUE_ADDED, OPTIONAL_ADDED,
 *                 CONSTRAINT_TIGHTENED
 * @param field    затронутое поле payload'а
 * @param breaking ломает ли backward-совместимость (см. правила в
 *                 {@link EventSchemaRegistry#checkBackwardCompatible})
 * @param message  человекочитаемое описание (попадает в лог/отчёт)
 */
public record CompatibilityChange(String code, String field, boolean breaking, String message) {

    // Коды breaking-изменений
    public static final String TYPE_CHANGED = "TYPE_CHANGED";
    public static final String FIELD_REMOVED = "FIELD_REMOVED";
    public static final String REQUIRED_ADDED = "REQUIRED_ADDED";
    public static final String ENUM_VALUE_REMOVED = "ENUM_VALUE_REMOVED";
    public static final String CONSTRAINT_TIGHTENED = "CONSTRAINT_TIGHTENED";
    // Коды допустимых (backward-совместимых) изменений
    public static final String OPTIONAL_ADDED = "OPTIONAL_ADDED";
    public static final String ENUM_VALUE_ADDED = "ENUM_VALUE_ADDED";
}
