package com.example.mq.common.dlq;

import com.example.mq.common.MqProperties;
import com.example.mq.common.metrics.ConsumerMetrics;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.function.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.Acknowledgment;

/**
 * ЗАГЛУШКА (ветка learn, P4): общая линия обработки Kafka-сообщения
 * (poison/DLQ/bounded retry, JSON Schema) вырезана — вернётся в задаче 14.
 *
 * <p>Эталон (тег reference/v1.0):
 * <pre>git show reference/v1.0:common/src/main/java/com/example/mq/common/dlq/KafkaConsumerPipeline.java</pre>
 *
 * <p>Было в эталоне: bounded retry в памяти listener'а (app.mq.retry),
 * публикация в DLT (kafka.send + confirm по таймауту app.mq.confirm-timeout),
 * причины DlqReasons, JSON Schema валидация (EventSchemaRegistry, задача 22),
 * correlation-id в MDC (задача 15), метрики (задачи 24/25).
 *
 * <p>Методы API сохраняют эталонные сигнатуры — бёны pipeline в сервисах
 * (KafkaConfig, задача 10) и saga-listener'ы (задача 19, P5) компилируются
 * без изменений; любой вызов бросает UnsupportedOperationException.
 */
public class KafkaConsumerPipeline {

    /** Этап 8C: разбор payload в типизированное событие (parser listener'а). */
    public interface Parser<E> {
        E parse(String payload) throws Exception;
    }

    /**
     * Проверка события: {@code null} — всё в порядке, строка — описание
     * нарушения (попадёт в заголовок причины DLT).
     */
    @FunctionalInterface
    public interface Validator<E> {
        String validate(E event);
    }

    public KafkaConsumerPipeline(KafkaTemplate<String, String> kafka,
                                 MqProperties properties,
                                 DlqMetrics metrics,
                                 String dltTopic,
                                 ObjectMapper objectMapper) {
    }

    public KafkaConsumerPipeline(KafkaTemplate<String, String> kafka,
                                 MqProperties properties,
                                 DlqMetrics metrics,
                                 ConsumerMetrics consumerMetrics,
                                 String dltTopic,
                                 ObjectMapper objectMapper) {
    }

    public KafkaConsumerPipeline(KafkaTemplate<String, String> kafka,
                                 MqProperties properties,
                                 DlqMetrics metrics,
                                 ConsumerMetrics consumerMetrics,
                                 String dltTopic,
                                 ObjectMapper objectMapper,
                                 com.example.mq.common.contract.EventSchemaRegistry schemaRegistry) {
    }

    /**
     * Обработать сообщение: parse -> валидация -> handler -> ack;
     * при ошибке — bounded retry, затем DLT (задача 14).
     */
    public <E> void process(ConsumerRecord<String, String> record, Acknowledgment ack,
                            String name, Parser<E> parser,
                            Validator<E> schema, Validator<E> business,
                            Consumer<E> handler) {
        throw new UnsupportedOperationException(
                "задача 14: обработка Kafka-сообщения через pipeline (parse -> валидация -> retry -> DLT)");
    }

    /**
     * Как process, но с проверкой версии схемы (EventEnvelope v1; задача 12/22).
     */
    public <E> void processVersioned(ConsumerRecord<String, String> record,
                                     Acknowledgment ack,
                                     String expectedType,
                                     Class<E> eventClass,
                                     Validator<E> schema, Validator<E> business,
                                     Consumer<E> handler) {
        throw new UnsupportedOperationException(
                "задача 14: processVersioned (Envelope + JSON Schema, DLT)");
    }

    /** Игнорировать сообщение (ack, без DLT): например, неизвестный «свой» тип. */
    public void skip(ConsumerRecord<String, String> record, Acknowledgment ack) {
        throw new UnsupportedOperationException(
                "задача 14: skip сообщения (ack) в KafkaConsumerPipeline");
    }

    /** Неизвестный тип события — в DLT (UNKNOWN_EVENT_TYPE). */
    public void unknownEventType(ConsumerRecord<String, String> record, Acknowledgment ack,
                                 String type) {
        throw new UnsupportedOperationException(
                "задача 14: unknownEventType -> DLT (UNKNOWN_EVENT_TYPE)");
    }
}
