package com.example.mq.tasks.test;

import org.springframework.http.HttpHeaders;
import org.springframework.http.ResponseEntity;
import org.springframework.web.client.RestTemplate;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.List;
import java.util.Map;

/**
 * RabbitMQ HTTP management API (плагин в образе
 * {@code rabbitmq:3.13-management-alpine}): типы exchange'ов, существование
 * очередей, bindings, глубина, unacked, delivery_count, pause/resume.
 *
 * <p>Прямая проверка состояния БРОКЕРА (не через сервисы и не через
 * consumption сообщений): 404 трактуется как «не существует» (null/0),
 * а не как исключение — топология в задачах ещё не реализована.
 */
public final class RabbitManagement {

    private final String base;
    private final RestTemplate rest;

    public RabbitManagement(TestRabbitBroker broker) {
        this.base = "http://" + broker.host() + ":" + broker.managementPort();
        this.rest = new RestTemplate();
        String token = Base64.getEncoder().encodeToString(
                (broker.username() + ":" + broker.password()).getBytes(StandardCharsets.UTF_8));
        rest.getInterceptors().add((request, body, execution) -> {
            request.getHeaders().set(HttpHeaders.AUTHORIZATION, "Basic " + token);
            return execution.execute(request, body);
        });
    }

    /** Тип exchange (direct/topic/fanout/...), null, если exchange нет. */
    public String exchangeType(String exchange) {
        Map<?, ?> m = get("/api/exchanges/%2F/" + exchange);
        return m == null ? null : (String) m.get("type");
    }

    /** Существует ли очередь. */
    public boolean queueExists(String queue) {
        return queueStats(queue) != null;
    }

    /** Статистика очереди (messages, messages_unacknowledged, delivery_count...), null если очереди нет. */
    public Map<?, ?> queueStats(String queue) {
        return get("/api/queues/%2F/" + queue);
    }

    /** Глубина очереди (ready-сообщения), 0 если очереди нет. */
    public int messages(String queue) {
        Map<?, ?> stats = queueStats(queue);
        return stats == null ? 0 : number(stats, "messages");
    }

    /** In-flight (доставлено, но не ack'нуто) сообщения, 0 если очереди нет. */
    public int unacked(String queue) {
        Map<?, ?> stats = queueStats(queue);
        return stats == null ? 0 : number(stats, "messages_unacknowledged");
    }

    /** Всего доставлений — рост = redelivery/requeue видно. */
    public long deliveryCount(String queue) {
        Map<?, ?> stats = queueStats(queue);
        return stats == null ? 0 : number(stats, "delivery_count");
    }

    /**
     * Всего ОПубликовано в очередь (накопительно, включая сообщения,
     * ушедшие по TTL-дед-леттеру без consumer'а) — для retry-очереди
     * это единственная метка её участия (у неё нет consumer'ов, и
     * delivery_count не растёт).
     */
    public long messagesPublished(String queue) {
        Map<?, ?> stats = queueStats(queue);
        return stats == null ? 0 : number(stats, "messages_published");
    }

    /** Routing keys bindings exchange -> очередь (пусто, если bindings нет). */
    public List<String> bindingKeys(String exchange, String queue) {
        List<?> bindings = getAsList("/api/bindings/%2F/e." + exchange + ".q." + queue);
        if (bindings == null) {
            return List.of();
        }
        return bindings.stream().map(b -> {
            Object key = ((Map<?, ?>) b).get("routing_key");
            return key == null ? null : key.toString();
        }).toList();
    }

    /** Приостановить доставку (сообщения накапливаются в ready) — для детерминированного чтения DLQ. */
    public void pause(String queue) {
        post("/api/queues/%2F/" + queue + "/pause");
    }

    /** Возобновить доставку. */
    public void resume(String queue) {
        post("/api/queues/%2F/" + queue + "/resume");
    }

    private static int number(Map<?, ?> stats, String key) {
        Object value = stats.get(key);
        return value instanceof Number n ? n.intValue() : 0;
    }

    private Map<?, ?> get(String path) {
        try {
            ResponseEntity<Map> response = rest.getForEntity(uri(path), Map.class);
            return response.getStatusCode().is2xxSuccessful() ? response.getBody() : null;
        } catch (Exception e) {
            return null; // 404/500 — ресурса нет
        }
    }

    private List<?> getAsList(String path) {
        try {
            ResponseEntity<List> response = rest.getForEntity(uri(path), List.class);
            return response.getStatusCode().is2xxSuccessful() ? response.getBody() : null;
        } catch (Exception e) {
            return null;
        }
    }

    private void post(String path) {
        try {
            rest.postForEntity(uri(path), null, Void.class);
        } catch (Exception e) {
            // 404/503 (очередь нет/уже паузная) — не критично для теста
        }
    }

    private URI uri(String path) {
        return URI.create(base + path);
    }
}
