package com.example.mq.common.contract;

import java.util.stream.Collectors;

/**
 * Несовместимое (breaking) изменение схемы события ОТКЛОНЕНО (этап 12).
 *
 * <p>Аналог отказа Schema Registry при {@code register}: новая версия не
 * становится частью контракта, producer не публикует события в этой
 * версии. Отчёт ({@link #report()}) — полный список breaking-изменений.
 */
public class IncompatibleSchemaException extends RuntimeException {

    private final CompatibilityReport report;

    public IncompatibleSchemaException(String eventType, int version,
                                       int previousVersion, CompatibilityReport report) {
        super("Incompatible schema change for " + eventType + " v" + previousVersion
                + " -> v" + version + ": "
                + report.breaking().stream()
                        .map(c -> c.code() + ": " + c.message())
                        .collect(Collectors.joining("; ")));
        this.report = report;
    }

    public CompatibilityReport report() {
        return report;
    }
}
