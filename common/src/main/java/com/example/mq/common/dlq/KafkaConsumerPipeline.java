package com.example.mq.common.dlq;

import com.example.mq.common.KafkaConstants;
import com.example.mq.common.MqProperties;
import com.example.mq.common.errors.EventPublishException;
import com.example.mq.common.errors.NonRetryableException;
import com.example.mq.common.errors.TransientException;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.Acknowledgment;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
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

    /**
     * Неудачные попытки публикации В DLT по записи (topic-partition-offset).
     * Используется только для лимита сброса (см. класс-джавадок).
     */
    private final Map<String, AtomicInteger> dltPublishFailures = new ConcurrentHashMap<>();

    public KafkaConsumerPipeline(KafkaTemplate<String, String> kafka,
                                 MqProperties properties,
                                 DlqMetrics metrics,
                                 String dltTopic) {
        this.kafka = kafka;
        this.properties = properties;
        this.metrics = metrics;
        this.dltTopic = dltTopic;
    }

    /**
     * Полная обработка одного «своего» события (типы уже dispatch'нуты
     * listener'ом): parse -> schema -> business -> (bounded) retry -> ack/DLT.
     */
    public <E> void process(ConsumerRecord<String, String> record, Acknowledgment ack,
                            String name, Parser<E> parser,
                            Validator<E> schema, Validator<E> business,
                            Consumer<E> handler) {
        E event;
        try {
            event = parser.parse(record.value());
        } catch (Exception e) {
            // Poison: тело не соответствует контракту — повторять бесполезно
            log.error("POISON record in {} (key={}, offset={}): cannot parse JSON: {}. "
                            + "Sending to DLT {} (value preview: {})",
                    record.topic(), record.key(), record.offset(),
                    e.toString(), dltTopic, preview(record.value()));
            toDlt(record, ack, DlqReasons.INVALID_JSON, e.getMessage());
            return;
        }

        String schemaError = safeValidate(schema, event);
        if (schemaError != null) {
            log.error("SCHEMA VIOLATION in {} (key={}, offset={}): {}. Sending to DLT {}",
                    record.topic(), record.key(), record.offset(), schemaError, dltTopic);
            toDlt(record, ack, DlqReasons.SCHEMA_VIOLATION, schemaError);
            return;
        }

        String businessError = safeValidate(business, event);
        if (businessError != null) {
            log.error("BUSINESS RULE VIOLATION in {} (key={}, offset={}): {}. Sending to DLT {}",
                    record.topic(), record.key(), record.offset(), businessError, dltTopic);
            toDlt(record, ack, DlqReasons.BUSINESS_RULE_VIOLATION, businessError);
            return;
        }

        log.info("Received {} from Kafka (key={}, offset={})",
                name, record.key(), record.offset());

        int maxRetries = properties.getRetry().getMaxRetries();
        for (int attempt = 0; ; attempt++) {
            try {
                handler.accept(event);
                metrics.recordProcessed(record.topic(), DlqMetrics.Outcome.SUCCESS);
                ack.acknowledge();
                return;
            } catch (TransientException | DataAccessException | EventPublishException e) {
                if (attempt < maxRetries) {
                    long delayMs = properties.getRetry().backoffMillis(attempt);
                    log.warn("Transient error ({}), in-memory retry {}/{} in {}ms",
                            e.getMessage(), attempt + 1, maxRetries, delayMs);
                    sleep(delayMs);
                    continue;
                }
                log.error("Retries exhausted ({} retries, last error: {}): sending {} "
                                + "to DLT {}",
                        maxRetries, e.getMessage(), name, dltTopic);
                toDlt(record, ack, DlqReasons.RETRY_EXHAUSTED,
                        "retries exhausted: " + e.getMessage());
                return;
            } catch (NonRetryableException e) {
                log.error("Non-retryable error while processing {} ({}): {}. Sending to DLT {} "
                                + "immediately",
                        name, record.key(), e.getMessage(), dltTopic);
                toDlt(record, ack, DlqReasons.NON_RETRYABLE, e.getMessage());
                return;
            } catch (Exception e) {
                // Неожиданная ошибка (NPE, баг и т.п.) — сразу DLT
                log.error("UNEXPECTED error while processing {} ({}): treating as "
                                + "non-retryable, sending to DLT {}",
                        name, record.key(), dltTopic, e);
                toDlt(record, ack, DlqReasons.UNEXPECTED, e.toString());
                return;
            }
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
        log.error("UNKNOWN event type '{}' in {} (key={}, offset={}): not in known "
                        + "vocabulary. Sending to DLT {} (value preview: {})",
                type, record.topic(), record.key(), record.offset(), dltTopic,
                preview(record.value()));
        toDlt(record, ack, DlqReasons.UNKNOWN_EVENT_TYPE, "unknown event type: " + type);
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
