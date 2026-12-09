package com.example.mq.common.contract;

import java.util.List;

/**
 * Результат проверки backward-совместимости двух версий схемы (этап 12).
 *
 * @param changes все найденные изменения (в т.ч. допустимые — для отчёта)
 */
public record CompatibilityReport(List<CompatibilityChange> changes) {

    /** Совместим = ни одного breaking-изменения. */
    public boolean isCompatible() {
        return changes.stream().noneMatch(CompatibilityChange::breaking);
    }

    /** Только breaking-изменения (причина отклонения). */
    public List<CompatibilityChange> breaking() {
        return changes.stream().filter(CompatibilityChange::breaking).toList();
    }
}
