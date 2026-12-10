package com.example.mq.common.dlq;

import com.example.mq.common.EventContracts;
import com.example.mq.common.EventEnvelope;
import com.example.mq.common.EventEnvelopeCodec;
import com.example.mq.common.KafkaConstants;
import com.example.mq.common.MqProperties;
import com.example.mq.common.errors.EventPublishException;
import com.example.mq.common.errors.NonRetryableException;
import com.example.mq.common.errors.TransientException;
import com.example.mq.common.metrics.ConsumerMetrics;
import com.example.mq.common.observation.CorrelationContext;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.Acknowledgment;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

/**
 * Этап 8C: ОБЩАЯ линия обработки Kafka-сообщения для всех consumer'ов
 * (ранее эта логика была скопирована по трижды — в каждый Kafka-listener;
 * 8C собирает её сюда, чтобы поведение poison/DLQ/replay было ОДНО для
 * order/payment/inventory).
 *
 * <p>Полный поток для записи из «полиглотного» топика:
 * <pre>
 *  запись
 *    |
 *    v
 *  [1] тип события (заголовок x-event-type)
 *        - не в общем словаре (unknown) --------> DLT (UNKNOWN_EVENT_TYPE)
 *        - известен, но не для меня  -> skip()  (ack, это норма для полиглота)
 *        - свой тип -> дальше
 *    v
 *  [2] parse JSON
 *        - не читается (poison)  --------------> DLT (INVALID_JSON)
 *    v
 *  [3] schema-проверка (EventValidation, обязательные поля)
 *        - нарушение  --------------------------------> DLT (SCHEMA_VIOLATION)
 *    v
 *  [4] business-проверка (допустимость значений)
 *        - нарушение  --------------------------------> DLT (BUSINESS_RULE_VIOLATION)
 *    v
 *  [5] бизнес-операция (handler, транзакция сервиса)
 *        - успех -> SUCCESS-метрика + ack (offset закоммичен)
 *        - TransientException / DataAccessException /
 *          EventPublishException -> bounded retry в памяти
 *          (app.mq.retry.max-retries + backoff)
 *            -> исчерпаны --------------------------> DLT (RETRY_EXHAUSTED)
 *        - NonRetryableException --------------------> DLT (NON_RETRYABLE)
 *        - другое (баг/NPE) --------------------------> DLT (UNEXPECTED)
 * </pre>
 *
 * <p>Все DLT-ветки: публикация в DLT-топик СИНХРОННО (acks=all), в заголовках
 * исходные заголовки события (кроме x-dl-*) + x-dl-source-topic +
 * x-dl-reason. Только после подтверждения DLT broker'ом — ack оригинала
 * (иначе redelivery: ни одно сообщение не теряется и не «зависает»).
 *
 * <p>Этап 9 (наблюдаемость): каждая запись, вошедшая в обработку «своего»
 * события, получает correlationId в MDC (заголовок x-correlation-id,
 * fallback — поле конверта) — все логи записи (получение, начало обработки,
 * успех, ошибка, retry, DLQ, дубликат в сервисном handler'е) несут
 * {@code [cid:...]}. Метрика mq.consumer.messages.received растёт на каждой
 * «своей» записи; skip (чужой тип полиглотного топика) не считается.
 *
 * <p>Защита партиции от head-of-line блокировки: если САМА DLT недоступна,
 * не-ack означает бесконечную redelivery одной записи — партиция встала бы
 * навсегда. Поэтому после {@code app.mq.dlt.max-publish-failures} неудачных
 * попыток запись СБРАСЫВАЕТСЯ (ack + loud error log + метрика
 * {@code mq.dlq.dropped}). Trade-off: одно потерянное сообщение vs вечный
 * стоп потока — для учебного проекта выбран остановка потока (README 8C).
 */
public class KafkaConsumerPipeline {

    private static final Logger log = LoggerFactory.getLogger(KafkaConsumerPipeline.class);

    /** Парсер JSON: checked-исключение — в DLT как INVALID_JSON. */
    @FunctionalInterface
    public interface Parser<E> {
        E parse(String json) throws Exception;
    }

    /**
     * Проверка события: {@code null} — всё в порядке, строка — описание
     * нарушения (попадёт в заголовок причины DLT).
     */
    @FunctionalInterface
    public interface Validator<E> {
        String validate(E event);
    }

    private final KafkaTemplate<String, String> kafka;
    private final MqProperties properties;
    private final DlqMetrics metrics;
    private final String dltTopic;
    /** Этап 8D: кодирование/декодирование конверта событий. */
    private final EventEnvelopeCodec codec;
    /**
     * Этап 8E: метрики производительности (processing time, error/retry rate).
     * Может быть null (старый конструктор без метрик) — finish() учитывает.
     */
    private final ConsumerMetrics consumerMetrics;
    /**
     * Этап 12: реестр JSON Schema (локальный аналог Schema Registry).
     * Может быть null (конструкторы без схем) — тогда payload не валидируется
     * по схеме, только контрактом конверта и классом схемы.
     */
    private final com.example.mq.common.contract.EventSchemaRegistry schemaRegistry;

    /**
     * Неудачные попытки публикации В DLT по записи (topic-partition-offset).
     * Используется только для лимита сброса (см. класс-джавадок).
     */
    private final Map<String, AtomicInteger> dltPublishFailures = new ConcurrentHashMap<>();

    /**
     * Этап 8E + 12: конструктор с метриками производительности (processing
     * time, error/retry rate) И JSON Schema (этап 12) — бены сервисов
     * передают общий для сервиса {@link ConsumerMetrics} (тег service) и
     * {@link com.example.mq.common.contract.EventSchemaRegistry#defaultRegistry()}.
     */
    public KafkaConsumerPipeline(KafkaTemplate<String, String> kafka,
                                 MqProperties properties,
                                 DlqMetrics metrics,
                                 ConsumerMetrics consumerMetrics,
                                 String dltTopic,
                                 ObjectMapper objectMapper,
                                 com.example.mq.common.contract.EventSchemaRegistry schemaRegistry) {
        this.kafka = kafka;
        this.properties = properties;
        this.metrics = metrics;
        this.consumerMetrics = consumerMetrics;
        this.dltTopic = dltTopic;
        this.codec = new EventEnvelopeCodec(objectMapper);
        this.schemaRegistry = schemaRegistry;
    }

    /**
     * Конструктор без 8E-метрик (тесты/совместимость): processing time и
     * error/retry rate не считаются, остальная механика идентична.
     */
    public KafkaConsumerPipeline(KafkaTemplate<String, String> kafka,
                                 MqProperties properties,
                                 DlqMetrics metrics,
                                 String dltTopic,
                                 ObjectMapper objectMapper) {
        this(kafka, properties, metrics, null, dltTopic, objectMapper, null);
    }

    /**
     * Этап 8E: конструктор с метриками производительности (processing time,
     * error/retry rate) — без JSON Schema (этап 12).
     */
    public KafkaConsumerPipeline(KafkaTemplate<String, String> kafka,
                                 MqProperties properties,
                                 DlqMetrics metrics,
                                 ConsumerMetrics consumerMetrics,
                                 String dltTopic,
                                 ObjectMapper objectMapper) {
        this(kafka, properties, metrics, consumerMetrics, dltTopic, objectMapper, null);
    }

    /**
     * Полная обработка одного «своего» события (типы уже dispatch'нуты
     * listener'ом): parse -> schema -> business -> (bounded) retry -> ack/DLT.
     *
     * <p>Этап 9: на входе — correlationId в MDC + метрика «получено»;
     * после обработки (успех/ошибка/DLT) — MDC убран (finally).
     */
    public <E> void process(ConsumerRecord<String, String> record, Acknowledgment ack,
                            String name, Parser<E> parser,
                            Validator<E> schema, Validator<E> business,
                            Consumer<E> handler) {
        CorrelationContext.begin(CorrelationContext.fromKafka(record.headers(), record.value()));
        if (consumerMetrics != null) {
            consumerMetrics.recordReceived();
        }
        try {
            doProcess(record, ack, name, parser, schema, business, handler);
        } finally {
            CorrelationContext.end();
        }
    }

    private <E> void doProcess(ConsumerRecord<String, String> record, Acknowledgment ack,
                               String name, Parser<E> parser,
                               Validator<E> schema, Validator<E> business,
                               Consumer<E> handler) {
        long startNanos = System.nanoTime();
        E event;
        try {
            event = parser.parse(record.value());
        } catch (Exception e) {
            // Poison: тело не соответствует контракту — повторять бесполезно
            log.error("POISON record in {} (key={}, offset={}): cannot parse JSON: {}. "
                            + "Sending to DLT {} (value preview: {})",
                    record.topic(), record.key(), record.offset(),
                    e.toString(), dltTopic, preview(record.value()));
            finish(name, startNanos, "error", DlqReasons.INVALID_JSON);
            toDlt(record, ack, DlqReasons.INVALID_JSON, e.getMessage());
            return;
        }
        // legacy-путь (плоский JSON): occurredAt неизвестен — e2e не меряем (null)
        handleParsed(record, ack, name, event, schema, business, handler, null);
    }

    /**
     * Этап 8D: обработка события в формате КОНВЕРТА с проверкой ВЕРСИИ
     * схемы. Полная проверка входа: конверт -> контракт -> версия -> payload.
     *
     * <p>Порядок (первая неудачная — причина в DLQ):
     * <ol>
     *   <li>тело — JSON-объект, payload — объект (иначе INVALID_JSON);
     *   <li>контракт конверта: eventId/occurredAt обязательны, eventType
     *       совпадает с x-event-type (иначе SCHEMA_VIOLATION);
     *   <li>ВЕРСИЯ: eventVersion в диапазоне [oldest, current] из
     *       {@link EventContracts}; иначе — REJECT + ERROR-лог + DLQ
     *       (UNSUPPORTED_EVENT_VERSION, без retry: повтор той же записи
     *       ничего не изменит);
     *   <li>payload -> класс схемы (иначе SCHEMA_VIOLATION);
     *   <li>общий хвост {@link #handleParsed}: schema/business, retry, handler.
     * </ol>
     *
     * <p>Понимает и новый конверт, и старый плоский JSON (5-8C): сообщения
     * «до» 8D в топиках/DLQ остаются читаемыми (backward compatibility).
     *
     * @param expectedType x-event-type из заголовка (dispatch уже проверил,
     *                     что тип в словаре)
     * @param eventClass   класс схемы payload'а текущей версии
     */
    public <E> void processVersioned(ConsumerRecord<String, String> record,
                                     Acknowledgment ack,
                                     String expectedType,
                                     Class<E> eventClass,
                                     Validator<E> schema, Validator<E> business,
                                     Consumer<E> handler) {
        // Этап 9: MDC + «получено» — до decode (cid из заголовка/тела)
        CorrelationContext.begin(CorrelationContext.fromKafka(record.headers(), record.value()));
        if (consumerMetrics != null) {
            consumerMetrics.recordReceived();
        }
        try {
            doProcessVersioned(record, ack, expectedType, eventClass, schema, business, handler);
        } finally {
            CorrelationContext.end();
        }
    }

    private <E> void doProcessVersioned(ConsumerRecord<String, String> record,
                                        Acknowledgment ack,
                                        String expectedType,
                                        Class<E> eventClass,
                                        Validator<E> schema, Validator<E> business,
                                        Consumer<E> handler) {
        long startNanos = System.nanoTime();
        // 1) декодирование конверта (не JSON / payload не объект -> INVALID_JSON)
        EventEnvelope env;
        try {
            env = codec.decode(record.value(), expectedType);
        } catch (EventEnvelopeCodec.InvalidEventException e) {
            log.error("POISON record in {} (key={}, offset={}): cannot parse event "
                            + "envelope: {}. Sending to DLT {} (value preview: {})",
                    record.topic(), record.key(), record.offset(), e.getMessage(),
                    dltTopic, preview(record.value()));
            finish(expectedType, startNanos, "error", DlqReasons.INVALID_JSON);
            toDlt(record, ack, DlqReasons.INVALID_JSON, e.getMessage());
            return;
        }

        // 2) контракт конверта: обязательные поля + согласованность типа
        String contractError = EventEnvelopeCodec.validateEnvelope(env, expectedType);
        if (contractError != null) {
            log.error("CONTRACT VIOLATION in {} (key={}, offset={}): {}. Sending to DLT {}",
                    record.topic(), record.key(), record.offset(), contractError, dltTopic);
            finish(expectedType, startNanos, "error", DlqReasons.SCHEMA_VIOLATION);
            toDlt(record, ack, DlqReasons.SCHEMA_VIOLATION, contractError);
            return;
        }

        // 3) версия схемы: вне [oldest, current] -> reject + DLQ + ERROR-лог
        EventContracts.VersionStatus status =
                EventContracts.versionStatus(env.eventType(), env.eventVersion());
        if (status == EventContracts.VersionStatus.UNKNOWN_TYPE) {
            // defensive: dispatch уже отфильтровал неизвестные типы
            log.error("UNKNOWN event type '{}' in {} (key={}, offset={}). Sending to DLT {}",
                    env.eventType(), record.topic(), record.key(), record.offset(), dltTopic);
            finish(expectedType, startNanos, "error", DlqReasons.UNKNOWN_EVENT_TYPE);
            toDlt(record, ack, DlqReasons.UNKNOWN_EVENT_TYPE,
                    "unknown event type: " + env.eventType());
            return;
        }
        if (status == EventContracts.VersionStatus.UNSUPPORTED) {
            log.error("UNSUPPORTED event version in {} (key={}, offset={}): {} has "
                            + "eventVersion={} while this consumer supports {}. "
                            + "Rejecting: sending to DLT {}",
                    record.topic(), record.key(), record.offset(), env.eventType(),
                    env.eventVersion(), EventContracts.supportedRange(env.eventType()), dltTopic);
            finish(expectedType, startNanos, "error", DlqReasons.UNSUPPORTED_EVENT_VERSION);
            toDlt(record, ack, DlqReasons.UNSUPPORTED_EVENT_VERSION,
                    env.eventType() + " eventVersion=" + env.eventVersion()
                            + " (" + EventContracts.supportedRange(env.eventType()) + ")");
            return;
        }

        // 3.5) Этап 12: JSON Schema (локальный аналог Schema Registry):
        // payload обязан проходить схему СВОЙ версии. Смена типа, потеря
        // обязательного поля, значение вне enum — несовместимое изменение
        // в данных: retry не поможет, запись -> DLT (SCHEMA_VIOLATION) + ERROR-лог.
        if (schemaRegistry != null) {
            var violations = schemaRegistry.validatePayload(
                    env.eventType(), env.effectiveVersion(), env.payload());
            if (!violations.isEmpty()) {
                log.error("SCHEMA VIOLATION in {} (key={}, offset={}): payload violates "
                                + "JSON schema for {} v{}: {}. Sending to DLT {}",
                        record.topic(), record.key(), record.offset(), env.eventType(),
                        env.effectiveVersion(), violations, dltTopic);
                finish(expectedType, startNanos, "error", DlqReasons.SCHEMA_VIOLATION);
                toDlt(record, ack, DlqReasons.SCHEMA_VIOLATION,
                        "payload violates JSON schema for " + env.eventType()
                                + " v" + env.effectiveVersion() + ": " + violations);
                return;
            }
        }

        // 4) payload -> класс схемы (битое/чужое тело -> SCHEMA_VIOLATION)
        E event;
        try {
            event = codec.toEvent(env, eventClass);
        } catch (com.fasterxml.jackson.core.JsonProcessingException e) {
            log.error("SCHEMA VIOLATION in {} (key={}, offset={}): payload does not match "
                            + "{} v{}: {}. Sending to DLT {}",
                    record.topic(), record.key(), record.offset(), env.eventType(),
                    env.effectiveVersion(), e.getOriginalMessage(), dltTopic);
            finish(expectedType, startNanos, "error", DlqReasons.SCHEMA_VIOLATION);
            toDlt(record, ack, DlqReasons.SCHEMA_VIOLATION, e.getOriginalMessage());
            return;
        }

        // 5) общий хвост: schema/business -> retry -> handler.
        // occurredAt из конверта — для end-to-end latency (этап 14)
        handleParsed(record, ack, expectedType, event, schema, business, handler,
                env.occurredAt());
    }

    /** Общий хвост конвейера: schema -> business -> handler с bounded retry. */
    private <E> void handleParsed(ConsumerRecord<String, String> record, Acknowledgment ack,
                                  String name, E event,
                                  Validator<E> schema, Validator<E> business,
                                  Consumer<E> handler, java.time.Instant occurredAt) {
        long startNanos = System.nanoTime();
        String schemaError = safeValidate(schema, event);
        if (schemaError != null) {
            log.error("SCHEMA VIOLATION in {} (key={}, offset={}): {}. Sending to DLT {}",
                    record.topic(), record.key(), record.offset(), schemaError, dltTopic);
            finish(name, startNanos, "error", DlqReasons.SCHEMA_VIOLATION);
            toDlt(record, ack, DlqReasons.SCHEMA_VIOLATION, schemaError);
            return;
        }

        String businessError = safeValidate(business, event);
        if (businessError != null) {
            log.error("BUSINESS RULE VIOLATION in {} (key={}, offset={}): {}. Sending to DLT {}",
                    record.topic(), record.key(), record.offset(), businessError, dltTopic);
            finish(name, startNanos, "error", DlqReasons.BUSINESS_RULE_VIOLATION);
            toDlt(record, ack, DlqReasons.BUSINESS_RULE_VIOLATION, businessError);
            return;
        }

        log.info("Received {} from Kafka (topic={}, partition={}, offset={}, key={})",
                name, record.topic(), record.partition(), record.offset(), record.key());

        int maxRetries = properties.getRetry().getMaxRetries();
        for (int attempt = 0; ; attempt++) {
            // Этап 9: начало бизнес-обработки (MDC уже держит correlationId)
            log.info("Processing {} (business processing started): key={}, offset={}, attempt={}",
                    name, record.key(), record.offset(), attempt + 1);
            try {
                handler.accept(event);
                metrics.recordProcessed(record.topic(), DlqMetrics.Outcome.SUCCESS);
                ack.acknowledge();
                long durationMs = Duration.ofNanos(System.nanoTime() - startNanos).toMillis();
                // Этап 9: успешная обработка (тайминг включает bounded retry-задержки)
                log.info("Processed {} successfully (ack, offset committed): key={}, offset={}, duration={}ms",
                        name, record.key(), record.offset(), durationMs);
                // Этап 14: e2e latency — от occurredAt в событии до обработки
                if (consumerMetrics != null && occurredAt != null) {
                    consumerMetrics.recordE2eLatency(name,
                            Duration.between(occurredAt, Instant.now()));
                }
                finish(name, startNanos, "success", null);
                return;
            } catch (TransientException | DataAccessException | EventPublishException e) {
                if (attempt < maxRetries) {
                    long delayMs = properties.getRetry().backoffMillis(attempt);
                    log.warn("Transient error ({}), in-memory retry {}/{} in {}ms",
                            e.getMessage(), attempt + 1, maxRetries, delayMs);
                    // Этап 8E: повторная попытка — в метрику retry rate
                    if (consumerMetrics != null) {
                        consumerMetrics.recordRetry();
                    }
                    sleep(delayMs);
                    continue;
                }
                log.error("Retries exhausted ({} retries, last error: {}): sending {} "
                                + "to DLT {}",
                        maxRetries, e.getMessage(), name, dltTopic);
                finish(name, startNanos, "error", DlqReasons.RETRY_EXHAUSTED);
                toDlt(record, ack, DlqReasons.RETRY_EXHAUSTED,
                        "retries exhausted: " + e.getMessage());
                return;
            } catch (NonRetryableException e) {
                log.error("Non-retryable error while processing {} ({}): {}. Sending to DLT {} "
                                + "immediately",
                        name, record.key(), e.getMessage(), dltTopic);
                finish(name, startNanos, "error", DlqReasons.NON_RETRYABLE);
                toDlt(record, ack, DlqReasons.NON_RETRYABLE, e.getMessage());
                return;
            } catch (Exception e) {
                // Неожиданная ошибка (NPE, баг и т.п.) — сразу DLT
                log.error("UNEXPECTED error while processing {} ({}): treating as "
                                + "non-retryable, sending to DLT {}",
                        name, record.key(), dltTopic, e);
                finish(name, startNanos, "error", DlqReasons.UNEXPECTED);
                toDlt(record, ack, DlqReasons.UNEXPECTED, e.toString());
                return;
            }
        }
    }

    /**
     * Этап 8E: фиксация времени обработки одного сообщения (от входа в
     * конвейер до ack/DLT — включая bounded retry-задержки) и, при ошибке,
     * счётчика ошибок (тип — код причины DLQ).
     */
    private void finish(String name, long startNanos, String result, String errorType) {
        if (consumerMetrics == null) {
            return;
        }
        consumerMetrics.recordProcessing(name, result,
                Duration.ofNanos(System.nanoTime() - startNanos));
        // Этап 9: исход обработки (success/error) — отдельный счётчик,
        // вызывается ровно один раз на сообщение (успех или любой исход DLQ)
        consumerMetrics.recordProcessed(result);
        // Этап 14: throughput — только успешная обработка считается
        // «поточной способностью» consumer'а
        if ("success".equals(result)) {
            consumerMetrics.recordThroughputTick();
        }
        if (errorType != null) {
            consumerMetrics.recordError(errorType);
        }
    }

    /**
     * Тип события известен (есть в общем словаре), но НЕ для этого сервиса —
     * нормальная ситуация для полиглотного топика: ack без обработки.
     */
    public void skip(ConsumerRecord<String, String> record, Acknowledgment ack) {
        metrics.recordProcessed(record.topic(), DlqMetrics.Outcome.SKIPPED);
        ack.acknowledge();
    }

    /**
     * Тип события НЕ в общем словаре — неизвестный consumer'у тип. НЕ
     * выбрасываем молча: в DLT (UNKNOWN_EVENT_TYPE), чтобы человек увидел,
     * что producer публикует то, что старые consumer'ы не понимают.
     */
    public void unknownEventType(ConsumerRecord<String, String> record, Acknowledgment ack,
                                 String type) {
        // Этап 9: cid в MDC — в ERROR-логе и в заголовках DLT запись
        // остаётся прослеживаемой
        CorrelationContext.begin(CorrelationContext.fromKafka(record.headers(), record.value()));
        try {
            log.error("UNKNOWN event type '{}' in {} (key={}, offset={}): not in known "
                            + "vocabulary. Sending to DLT {} (value preview: {})",
                    type, record.topic(), record.key(), record.offset(), dltTopic,
                    preview(record.value()));
            if (consumerMetrics != null) {
                consumerMetrics.recordError(DlqReasons.UNKNOWN_EVENT_TYPE);
                consumerMetrics.recordProcessed("error");
            }
            toDlt(record, ack, DlqReasons.UNKNOWN_EVENT_TYPE, "unknown event type: " + type);
        } finally {
            CorrelationContext.end();
        }
    }

    // ============================ DLT ============================

    /**
     * Публикация в DLT + ack (или, если DLT недоступна: лимит сброса).
     * Метрика mq.dlq.events (тег reason) ставится на входе.
     */
    private void toDlt(ConsumerRecord<String, String> record, Acknowledgment ack,
                       String code, String detail) {
        metrics.recordDlq(dltTopic, code);
        if (publishToDlt(record, DlqReasons.reason(code, detail))) {
            dltPublishFailures.remove(keyOf(record));
            ack.acknowledge();
            return;
        }
        // DLT не подтверждена. Красим запись «красным» и ограничиваем число
        // повторных попыток, чтобы одна запись не заблокировала партицию.
        int failures = dltPublishFailures
                .computeIfAbsent(keyOf(record), k -> new AtomicInteger())
                .incrementAndGet();
        int max = Math.max(1, properties.getDlt().getMaxPublishFailures());
        if (failures >= max) {
            dltPublishFailures.remove(keyOf(record));
            metrics.recordDropped(dltTopic);
            log.error("DLT {} unavailable {} times in a row for record (key={}, offset={}): "
                            + "DROPPING record (ack) to keep the partition moving. "
                            + "The message is LOST — check broker/DLT topic!",
                    dltTopic, failures, record.key(), record.offset());
            ack.acknowledge();
        } else {
            log.error("DLT {} publish failed (attempt {}/{}), record (key={}, offset={}) "
                            + "will be redelivered (no ack)",
                    dltTopic, failures, max, record.key(), record.offset());
        }
    }

    /**
     * Запись в dead-letter topic: тот же key и value (исходный JSON),
     * ВСЕ исходные заголовки события (кроме x-dl-*, чтобы цикл
     * replay->DLT->replay не накапливал их) + x-dl-source-topic + x-dl-reason.
     * СИНХРОННО: ждём подтверждения брокера (acks=all).
     *
     * @return true, если DLT-запись подтверждена (можно ack оригинала);
     *         false — оригинал НЕ ack'им (redelivery или сброс по лимиту)
     */
    private boolean publishToDlt(ConsumerRecord<String, String> record, String reason) {
        try {
            ProducerRecord<String, String> dl = new ProducerRecord<>(
                    dltTopic, record.key(), record.value());
            // исходные заголовки события (x-event-type, correlationId и т.п.) —
            // они нужны replay (KafkaDlqReplayer перепубликует запись с ними)
            for (org.apache.kafka.common.header.Header h : record.headers()) {
                if (!h.key().startsWith("x-dl-")) {
                    dl.headers().add(h.key(), h.value());
                }
            }
            dl.headers().add(KafkaConstants.DL_SOURCE_TOPIC_HEADER,
                    record.topic().getBytes(StandardCharsets.UTF_8));
            dl.headers().add(KafkaConstants.DL_REASON_HEADER,
                    reason.getBytes(StandardCharsets.UTF_8));
            kafka.send(dl).get(properties.getConfirmTimeout().toMillis(), TimeUnit.MILLISECONDS);
            return true;
        } catch (Exception e) {
            log.error("Failed to publish to DLT {} (key={}, reason={}): {}",
                    dltTopic, record.key(), reason, e.getMessage());
            return false;
        }
    }

    private static String keyOf(ConsumerRecord<String, String> record) {
        return record.topic() + "-" + record.partition() + "-" + record.offset();
    }

    private static <E> String safeValidate(Validator<E> validator, E event) {
        if (validator == null) {
            return null;
        }
        try {
            return validator.validate(event);
        } catch (Exception e) {
            // Сбой самой проверки — не причина терять событие в retry-цикле:
            // это баг проверки, отправляем в DLT как unexpected.
            return "validator error: " + e.toString();
        }
    }

    private static void sleep(long ms) {
        try {
            Thread.sleep(Duration.ofMillis(ms).toMillis());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static String preview(String value) {
        if (value == null) {
            return "<null>";
        }
        return value.length() > 200 ? value.substring(0, 200) + "..." : value;
    }
}
