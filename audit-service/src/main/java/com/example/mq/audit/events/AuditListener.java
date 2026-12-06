package com.example.mq.audit.events;

import com.example.mq.audit.domain.AuditEntry;
import com.example.mq.audit.persistence.AuditEntryRepository;
import com.example.mq.common.RabbitConstants;
import com.example.mq.common.metrics.ConsumerMetrics;
import com.example.mq.common.observation.CorrelationContext;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;

/**
 * Consumer аудита (этап 4): получает КОПИЮ ВСЕХ событий через fanout.
 *
 * <p>Очередь {@code audit.events} связана с FANOUT exchange
 * ({@code orders.fanout}): у fanout нет ни routing key, ни фильтра —
 * каждое опубликованное в exchange сообщение попадает в ВСЕ связанные
 * очереди. Поэтому audit «полиглотный»: он не знает и не должен знать
 * типы событий — записывает их как есть (тип из заголовка __TypeId__,
 * eventId/correlationId/occurredAt — из JSON, тело — строкой).
 *
 * <p>Добавление НОВОГО события в систему ничего не требует от аудита:
 * новый publisher просто публикует в orders.fanout — копия появится сама.
 *
 * <p>Надёжность упрощена (auto-ack, ошибки логируются): сбой аудита не
 * должен мешать остальным consumer'ам.
 *
 * <p>Этап 9: correlationId из AMQP-заголовка (fallback — поле JSON) попадает
 * в MDC на время обработки (логи несут [cid:...]); метрики received/
 * processed через ConsumerMetrics (может быть null — упрощённые тесты).
 */
@Component
public class AuditListener {

    private static final Logger log = LoggerFactory.getLogger(AuditListener.class);

    private final ObjectMapper objectMapper;
    private final AuditEntryRepository audit;
    /** Этап 9: метрики consumer'а (mq.consumer.*); null — без метрик (тесты). */
    private final ConsumerMetrics consumerMetrics;

    public AuditListener(ObjectMapper objectMapper, AuditEntryRepository audit) {
        this(objectMapper, audit, null);
    }

    /** Этап 9: конструктор с ConsumerMetrics (инжектится из RabbitConfig). */
    public AuditListener(ObjectMapper objectMapper, AuditEntryRepository audit,
                         ConsumerMetrics consumerMetrics) {
        this.objectMapper = objectMapper;
        this.audit = audit;
        this.consumerMetrics = consumerMetrics;
    }

    /**
     * Auto-ack: сообщение ack'ется при доставке; ошибки логируются и не
     * бросаются — доставка другим consumer'ам не затрагивается.
     */
    @RabbitListener(queues = RabbitConstants.AUDIT_QUEUE, id = RabbitConstants.AUDIT_QUEUE)
    public void onMessage(Message rawMessage) {
        // Этап 9: correlationId в MDC на всё время обработки (finally —
        // обязательно: поток listener'а переиспользуется)
        CorrelationContext.begin(CorrelationContext.fromRabbit(rawMessage));
        if (consumerMetrics != null) {
            consumerMetrics.recordReceived();
        }
        long startNanos = System.nanoTime();
        boolean success = true;
        try {
            handle(rawMessage);
            if (consumerMetrics != null) {
                consumerMetrics.recordProcessed("success");
            }
        } catch (Exception e) {
            success = false;
            log.error("Audit processing FAILED: {} — acked anyway (simplified reliability)",
                    e.getMessage());
            if (consumerMetrics != null) {
                consumerMetrics.recordProcessed("error");
                consumerMetrics.recordError("unexpected");
            }
        } finally {
            if (consumerMetrics != null) {
                consumerMetrics.recordProcessing("Audit",
                        success ? "success" : "error",
                        Duration.ofNanos(System.nanoTime() - startNanos));
            }
            CorrelationContext.end();
        }
    }

    void handle(Message rawMessage) throws Exception {
        Map<String, Object> headers = rawMessage.getMessageProperties().getHeaders();
        Object typeId = headers.get(RabbitConstants.TYPE_ID_HEADER);
        String type = typeId == null ? "unknown" : typeId.toString();

        String payload = new String(rawMessage.getBody(), StandardCharsets.UTF_8);

        // eventId/correlationId/occurredAt извлекаем «универсально» из JSON:
        // fanout-получатель не зависит от конкретных типов событий.
        UUID eventId = null;
        String correlationId = null;
        Instant occurredAt = null;
        try {
            JsonNode node = objectMapper.readTree(payload);
            if (node.path("eventId").isTextual()) {
                eventId = UUID.fromString(node.path("eventId").asText());
            }
            if (node.path("correlationId").isTextual()) {
                correlationId = node.path("correlationId").asText();
            }
            if (node.path("occurredAt").isTextual()) {
                occurredAt = Instant.parse(node.path("occurredAt").asText());
            }
        } catch (Exception ignored) {
            // битое тело: eventId остаётся null — id строки сгенерируем
        }

        audit.save(AuditEntry.of(
                eventId != null ? eventId : UUID.randomUUID(),
                type, correlationId, payload, occurredAt));

        log.info("[AUDIT] {} (eventId={}, correlationId={}) stored to audit_entries",
                type, eventId, correlationId);
    }
}
