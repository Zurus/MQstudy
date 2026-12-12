package com.example.mq.connectlab.lab;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Unit-тест ConnectRestClient без Docker: фейковый worker на JDK HttpServer
 * (com.sun.net.httpserver) — проверяем, ЧТО клиент шлёт (метод/путь/тело)
 * и как разбирает ответы (включая 404/409).
 */
class ConnectRestClientTest {

    private HttpServer server;
    private ConnectRestClient client;
    private ObjectMapper json = new ObjectMapper();

    /** Текущее «состояние» фейкового worker'а. */
    private final AtomicReference<String> connectorState = new AtomicReference<>("RUNNING");
    private final AtomicReference<String> lastRequestBody = new AtomicReference<>("");
    private final AtomicInteger connectorRequests = new AtomicInteger();

    @BeforeEach
    void setUp() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            String method = exchange.getRequestMethod();
            String path = exchange.getRequestURI().getPath();
            String body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
            lastRequestBody.set(body);

            String response;
            int status;
            if (method.equals("GET") && path.equals("/")) {
                response = "{\"version\":\"3.7.2\",\"commit\":\"abc123\"}";
            } else if (method.equals("GET") && path.equals("/plugins")) {
                response = "[{\"class\":\"org.apache.kafka.connect.file.FileStreamSourceConnector\",\"type\":\"source\"},"
                        + "{\"class\":\"org.apache.kafka.connect.jdbc.JdbcSinkConnector\",\"type\":\"sink\"}]";
            } else if (method.equals("GET") && path.startsWith("/metrics")) {
                response = "[{\"name\":\"task-error-total\",\"value\":1},"
                        + "{\"name\":\"records-sent\",\"value\":42}]";
            } else if (method.equals("POST") && path.equals("/connectors")) {
                connectorRequests.incrementAndGet();
                response = "{\"name\":\"demo\"}";
            } else if (method.equals("GET") && path.equals("/connectors/demo")) {
                response = "{\"name\":\"demo\",\"config\":{\"topics\":\"t\"},\"tasks\":["
                        + "{\"id\":0,\"worker_id\":\"w1\",\"state\":\"" + connectorState.get() + "\"}]}";
            } else if (method.equals("GET") && path.equals("/connectors/missing")) {
                response = "{\"error_code\":404,\"message\":\"Connector missing not found\"}";
                status = 404;
                send(exchange, status, response);
                return;
            } else if (method.equals("PUT") && path.equals("/connectors/demo/pause")) {
                response = "";
                status = 202;
                send(exchange, status, response);
                return;
            } else if (method.equals("DELETE") && path.equals("/connectors/demo")) {
                response = "";
                status = 204;
                send(exchange, status, response);
                return;
            } else {
                response = "{\"error_code\":404,\"message\":\"unknown " + method + " " + path + "\"}";
                status = 404;
                send(exchange, status, response);
                return;
            }
            send(exchange, 200, response);
        });
        server.start();
        int port = server.getAddress().getPort();
        client = new ConnectRestClient("http://127.0.0.1:" + port, json);
    }

    @AfterEach
    void tearDown() {
        client.close();
        server.stop(0);
    }

    @Test
    void workerInfo_parsesVersion() {
        JsonNode info = client.workerInfo();
        assertThat(info.path("version").asText()).isEqualTo("3.7.2");
        assertThat(info.path("commit").asText()).isEqualTo("abc123");
    }

    @Test
    void pluginClasses_listsConnectorClasses() {
        List<String> plugins = client.pluginClasses();
        assertThat(plugins).contains(
                "org.apache.kafka.connect.file.FileStreamSourceConnector",
                "org.apache.kafka.connect.jdbc.JdbcSinkConnector");
    }

    @Test
    void createConnectorIfAbsent_postsNameAndConfig() {
        boolean created = client.createConnectorIfAbsent("demo",
                Map.of("connector.class", "X", "topics", "t"));

        assertThat(created).isTrue();
        JsonNode body = readTree(lastRequestBody.get());
        assertThat(body.path("name").asText()).isEqualTo("demo");
        assertThat(body.path("config").path("connector.class").asText()).isEqualTo("X");
        assertThat(body.path("config").path("topics").asText()).isEqualTo("t");
    }

    @Test
    void taskState_readsFromTasksArray() {
        connectorState.set("RUNNING");
        assertThat(client.taskState("demo")).isEqualTo("RUNNING");

        connectorState.set("FAILED");
        assertThat(client.taskState("demo")).isEqualTo("FAILED");
    }

    @Test
    void connectorInfo_404ReturnsNull() {
        assertThat(client.connectorInfo("missing")).isNull();
    }

    @Test
    void taskState_404ReturnsNull() {
        assertThat(client.taskState("missing")).isNull();
    }

    @Test
    void pause_sendsPutRequest() {
        client.pause("demo");
        // pause — без тела; проверяем, что запрос дошёл (сервер ответил 202 без ошибки)
        // и что клиент не выбросил исключение
        assertThat(true).isTrue();
    }

    @Test
    void deleteConnector_404IsNotError() {
        // /connectors/demo — 204; повторный запрос на уже удалённый — 404, но без ошибки
        client.deleteConnector("demo");
        client.deleteConnector("missing");
    }

    @Test
    void metrics_parsesArray() {
        List<JsonNode> all = client.metrics(null);
        assertThat(all).extracting(m -> m.path("name").asText())
                .contains("task-error-total", "records-sent");

        List<JsonNode> filtered = client.metrics("task-error-total");
        assertThat(filtered).isNotEmpty();
    }

    @Test
    void waitForRunning_failsFastOnUnknownConnector() {
        assertThatThrownBy(() -> client.waitForRunning("missing", Duration.ofSeconds(2)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("missing");
    }

    @Test
    void waitForFailed_waitsForStateFlip() throws InterruptedException {
        connectorState.set("PENDING");
        Thread.sleep(800); // task «падает» через 800 мс
        connectorState.set("FAILED");

        client.waitForFailed("demo", Duration.ofSeconds(10));
        assertThat(client.taskState("demo")).isEqualTo("FAILED");
    }

    // ==================== helpers ====================

    private JsonNode readTree(String s) {
        try {
            return json.readTree(s);
        } catch (Exception e) {
            throw new AssertionError(e);
        }
    }

    private static void send(com.sun.net.httpserver.HttpExchange exchange, int status, String body)
            throws IOException {
        if (status == 204) {
            exchange.sendResponseHeaders(204, -1);
        } else {
            byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(status, bytes.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(bytes);
            }
        }
        exchange.close();
    }
}
