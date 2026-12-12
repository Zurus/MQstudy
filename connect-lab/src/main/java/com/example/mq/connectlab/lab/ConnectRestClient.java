package com.example.mq.connectlab.lab;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Тонкий клиент REST API Kafka Connect worker'а (порт 8083).
 *
 * <p>Мы НЕ подключаем kafka-connect-зависимости в лабораторию: управление
 * коннекторами — это обычный HTTP (create/status/pause/resume/delete/metrics),
 * а «правда» проверяется независимо — через Kafka (темы, offsets, lag) и
 * напрямую в Postgres (строки в sink-таблицах).
 *
 * <p>Ключевые endpoints (REST):
 * <pre>
 *   GET    /                          — версия worker'а
 *   GET    /plugins                   — доступные коннекторы
 *   POST   /connectors                — создать коннектор {name, config}
 *   GET    /connectors/{name}         — status: RUNNING/PAUSED/FAILED/PENDING + tasks
 *   PUT    /connectors/{name}/pause   — пауза
 *   PUT    /connectors/{name}/resume  — продолжить
 *   DELETE /connectors/{name}         — удалить
 *   GET    /metrics                   — метрики worker'а (Micrometer-JSON)
 * </pre>
 */
public class ConnectRestClient implements AutoCloseable {

    /** Ошибка REST API с кодом и телом ответа (409 — дубль, 500 — сбой worker'а и т.д.). */
    public static class ConnectApiException extends RuntimeException {
        public final int status;
        public final String body;
        public ConnectApiException(String msg, int status, String body) {
            super(msg + " [http=" + status + "] body=" + body);
            this.status = status;
            this.body = body;
        }
    }

    private final String baseUrl;
    private final HttpClient http;
    private final ObjectMapper json;

    public ConnectRestClient(String baseUrl, ObjectMapper json) {
        this.baseUrl = baseUrl.endsWith("/") ? baseUrl.substring(0, baseUrl.length() - 1) : baseUrl;
        this.json = json;
        this.http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build();
    }

    // ==================== worker ====================

    /** GET / — информация о worker'е (version, commit). */
    public JsonNode workerInfo() {
        HttpResponse<String> r = send("GET", "/", null);
        return parse(r);
    }

    /** GET /plugins — имена классов доступных коннекторов. */
    public List<String> pluginClasses() {
        JsonNode arr = parse(send("GET", "/plugins", null));
        List<String> out = new ArrayList<>();
        arr.forEach(n -> out.add(n.path("class").asText()));
        return out;
    }

    /** GET /metrics?name=... — метрики worker'а (массив; name — фильтр, может быть null). */
    public List<JsonNode> metrics(String nameFilter) {
        String path = nameFilter == null ? "/metrics" : "/metrics?name=" + nameFilter;
        JsonNode arr = parse(send("GET", path, null));
        List<JsonNode> out = new ArrayList<>();
        arr.forEach(out::add);
        return out;
    }

    // ==================== коннекторы ====================

    /**
     * POST /connectors — создать коннектор.
     * @return true, если создан; false, если уже существовал (409)
     */
    public boolean createConnectorIfAbsent(String name, Map<String, String> config) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("name", name);
        body.put("config", config);
        try {
            send("POST", "/connectors", body);
            return true;
        } catch (ConnectApiException e) {
            if (e.status == 409) {
                return false;
            }
            throw e;
        }
    }

    /** GET /connectors/{name} — статус (null, если коннектора нет — 404). */
    public JsonNode connectorInfo(String name) {
        try {
            return parse(send("GET", "/connectors/" + name, null));
        } catch (ConnectApiException e) {
            if (e.status == 404) {
                return null;
            }
            throw e;
        }
    }

    /** Состояние задачи коннектора (первая задача): RUNNING/PAUSED/FAILED/PENDING/UNASSIGNED. */
    public String taskState(String name) {
        JsonNode info = connectorInfo(name);
        if (info == null) {
            return null;
        }
        JsonNode tasks = info.path("tasks");
        if (tasks.isArray() && tasks.size() > 0) {
            return tasks.get(0).path("state").asText();
        }
        return info.path("status").path("state").asText("UNKNOWN");
    }

    /** PUT /connectors/{name}/pause. */
    public void pause(String name) {
        send("PUT", "/connectors/" + name + "/pause", null);
    }

    /** PUT /connectors/{name}/resume. */
    public void resume(String name) {
        send("PUT", "/connectors/" + name + "/resume", null);
    }

    /** DELETE /connectors/{name} — 404 не ошибка (уже нет). */
    public void deleteConnector(String name) {
        try {
            send("DELETE", "/connectors/" + name, null);
        } catch (ConnectApiException e) {
            if (e.status != 404) {
                throw e;
            }
        }
    }

    // ==================== ожидание ====================

    /** Ждём, пока задача коннектора станет RUNNING. */
    public void waitForRunning(String name, Duration timeout) {
        waitForState(name, List.of("RUNNING"), timeout);
    }

    /** Ждём, пока задача коннектора станет FAILED. */
    public void waitForFailed(String name, Duration timeout) {
        waitForState(name, List.of("FAILED"), timeout);
    }

    private void waitForState(String name, List<String> states, Duration timeout) {
        long deadline = System.currentTimeMillis() + timeout.toMillis();
        String last = null;
        while (System.currentTimeMillis() < deadline) {
            last = taskState(name);
            if (last != null && states.contains(last)) {
                return;
            }
            sleepQuiet(500);
        }
        throw new IllegalStateException("Коннектор " + name + " не в состоянии " + states
                + " за " + timeout + " (последнее: " + last + ")");
    }

    /** Ждём, пока worker ответит на GET / (REST поднялся). */
    public void waitForWorkerUp(Duration timeout) {
        long deadline = System.currentTimeMillis() + timeout.toMillis();
        String last = null;
        while (System.currentTimeMillis() < deadline) {
            try {
                JsonNode info = workerInfo();
                if (info.has("version")) {
                    return;
                }
            } catch (Exception e) {
                last = e.getMessage();
            }
            sleepQuiet(1_000);
        }
        throw new IllegalStateException("Connect worker не поднялся за " + timeout + " (последняя ошибка: " + last + ")");
    }

    @Override
    public void close() {
        // JDK HttpClient без отдельных ресурсов (executor общий) — закрывать нечего
    }

    // ==================== http ====================

    private HttpResponse<String> send(String method, String path, Object body) {
        try {
            HttpRequest.Builder b = HttpRequest.newBuilder()
                    .uri(URI.create(baseUrl + path))
                    .timeout(Duration.ofSeconds(30))
                    .header("Accept", "application/json");
            if (body != null) {
                b.header("Content-Type", "application/json");
                b.method(method, HttpRequest.BodyPublishers.ofString(json.writeValueAsString(body)));
            } else {
                b.method(method, HttpRequest.BodyPublishers.noBody());
            }
            HttpResponse<String> r = http.send(b.build(), HttpResponse.BodyHandlers.ofString());
            if (r.statusCode() >= 400) {
                throw new ConnectApiException("REST " + method + " " + path + " -> " + r.statusCode(),
                        r.statusCode(), r.body());
            }
            return r;
        } catch (com.fasterxml.jackson.core.JsonProcessingException e) {
            throw new IllegalStateException("bad request body: " + e.getMessage(), e);
        } catch (java.io.IOException e) {
            throw new IllegalStateException("REST " + method + " " + path + ": " + e.getMessage(), e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted", e);
        }
    }

    private JsonNode parse(HttpResponse<String> r) {
        if (r.body() == null || r.body().isBlank()) {
            return json.createObjectNode();
        }
        try {
            return json.readTree(r.body());
        } catch (Exception e) {
            throw new IllegalStateException("bad REST response: " + r.body(), e);
        }
    }

    private static void sleepQuiet(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
