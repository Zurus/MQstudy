package com.example.mq.tasks.test;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Парсер Prometheus-экспозиции (GET /actuator/prometheus) — чтение
 * метрик тестами напрямую (задача 24-26: mq.* в prometheus-формате).
 *
 * <p>Метрики Micrometer в экспозиции: counter {@code mq.x.y} →
 * {@code mq_x_y_total}, timer {@code mq.x.y} → {@code mq_x_y_seconds_*},
 * gauge {@code mq.x.y} → {@code mq_x_y} (как есть).
 *
 * <p>Сопоставление тегов ПОДМНОЖЕСТВЕННОЕ: переданные пары key=value
 * должны быть подмножеством тегов строки (лишние теги у метрики
 * игнорируются — студент может добавить свои теги без поломки тестов).
 */
public final class Prom {

    private static final Pattern LINE = Pattern.compile(
            "^([a-zA-Z_:][a-zA-Z0-9_:]*)(?:\\{([^}]*)\\})?\\s+([-+0-9.eEa-zA-Z]+)\\s*$");

    private Prom() {
    }

    /**
     * Сумма значений всех строк с метрикой {@code metricName}, чьи теги
     * содержат ВСЕ пары из {@code tags}.
     *
     * @return сумма; 0.0, если подходящих строк нет
     */
    public static double sum(String body, String metricName, Map<String, String> tags) {
        double total = 0;
        for (String line : body.split("\n")) {
            Matcher m = LINE.matcher(line.trim());
            if (!m.matches() || !metricName.equals(m.group(1))) {
                continue;
            }
            Map<String, String> lineTags = parseTags(m.group(2));
            if (containsAll(lineTags, tags)) {
                total += Double.parseDouble(m.group(3));
            }
        }
        return total;
    }

    /** Есть ли хотя бы одна строка с метрикой и подмножеством тегов. */
    public static boolean exists(String body, String metricName, Map<String, String> tags) {
        for (String line : body.split("\n")) {
            Matcher m = LINE.matcher(line.trim());
            if (!m.matches() || !metricName.equals(m.group(1))) {
                continue;
            }
            if (containsAll(parseTags(m.group(2)), tags)) {
                return true;
            }
        }
        return false;
    }

    private static boolean containsAll(Map<String, String> lineTags, Map<String, String> tags) {
        for (Map.Entry<String, String> e : tags.entrySet()) {
            if (!e.getValue().equals(lineTags.get(e.getKey()))) {
                return false;
            }
        }
        return true;
    }

    private static Map<String, String> parseTags(String tagsPart) {
        Map<String, String> out = new LinkedHashMap<>();
        if (tagsPart == null || tagsPart.isBlank()) {
            return out;
        }
        for (String pair : tagsPart.split(",\\s*")) {
            int eq = pair.indexOf('=');
            if (eq < 0) {
                continue;
            }
            String key = pair.substring(0, eq).trim();
            String value = pair.substring(eq + 1).trim();
            if (value.length() >= 2 && value.startsWith("\"") && value.endsWith("\"")) {
                value = value.substring(1, value.length() - 1);
            }
            out.put(key, value);
        }
        return out;
    }
}
