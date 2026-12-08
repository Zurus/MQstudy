package com.example.mq.order.api;

import com.example.mq.common.KafkaConstants;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.UUID;

/**
 * Этап 10 (финальный учебный инцидент): аварийные/учебные действия,
 * недоступные «в белую» через бизнес-API.
 *
 * <p><b>Поисковое (poison) сообщение</b> ({@code POST /internal/incident/poison}):
 * публикует в orders.events запись с заголовком x-event-type=OrderCreated
 * и НАРУШЕННЫМ телом (не JSON / битый конверт). payment-service не сможет
 * разобрать её НИКОГДА (повторы бессмысленны) — по bounded retry (3)
 * сообщение уйдёт в orders.events.dlt (reason INVALID_JSON), а ОСТАЛЬНЫЕ
 * сообщения (другие ключи/партиции) продолжат обрабатываться — «яд»
 * блокирует только свой хвост партиции.
 *
 * <p>Параметр key (orderId) — опционально: если задан, poison попадает в
 * ту же партицию, что и события этого заказа (показывает «хвост» партиции
 * после яда: следующий заказ с тем же ключом обработается только ПОСЛЕ
 * увода poison в DLT).
 *
 * <p>Тело запроса — произвольная строка poison (по умолчанию — не-JSON).
 * Тело — НЕ событие и НЕ конверт, поэтому это НЕ про схему, а именно про
 * «мусор в потоке» (например, ошибочный publish из чужого сервиса).
 *
 * <p>Только Kafka-режим (app.kafka.enabled=true) — в Rabbit-режиме poison
 * обрабатывается retry+DLX топологии (см. README «Этап 4»).
 */
@RestController
@RequestMapping("/internal/incident")
@ConditionalOnProperty(prefix = "app.kafka", name = "enabled", havingValue = "true")
public class IncidentSimulatorController {

    private static final Logger log = LoggerFactory.getLogger(IncidentSimulatorController.class);

    /** По умолчанию — не-JSON: consumer'ы уйдут в DLT с reason INVALID_JSON. */
    public static final String DEFAULT_POISON_BODY = "{{{this is not valid json — poison message (stage 10)";

    private final KafkaTemplate<String, String> kafka;

    public IncidentSimulatorController(KafkaTemplate<String, String> kafka) {
        this.kafka = kafka;
    }

    /**
     * Отправить poison-сообщение в orders.events (x-event-type=OrderCreated).
     *
     * @param key  ключ записи (обычно orderId); null — случайный
     * @param body тело poison (пусто/отсутствует — не-JSON по умолчанию)
     * @return 200 с ключом/offset'ом отправленного сообщения
     */
    @PostMapping("/poison")
    public ResponseEntity<Map<String, Object>> poison(
            @RequestParam(name = "key", required = false) String key,
            @RequestBody(required = false) String body) throws Exception {
        String recordKey = (key == null || key.isBlank()) ? UUID.randomUUID().toString() : key;
        String value = (body == null || body.isBlank()) ? DEFAULT_POISON_BODY : body;

        org.apache.kafka.clients.producer.ProducerRecord<String, String> record =
                new org.apache.kafka.clients.producer.ProducerRecord<>(
                        KafkaConstants.ORDERS_EVENTS_TOPIC, recordKey, value);
        record.headers().add(KafkaConstants.EVENT_TYPE_HEADER,
                KafkaConstants.EVENT_ORDER_CREATED.getBytes(StandardCharsets.UTF_8));

        // .get() — блокирующая отправка: 200 = брокер подтвердил (acks=all)
        var meta = kafka.send(record).get().getRecordMetadata();
        log.warn("POISON message published to {} (key={}, partition={}, offset={}, body={})",
                KafkaConstants.ORDERS_EVENTS_TOPIC, recordKey, meta.partition(), meta.offset(),
                value.length() > 120 ? value.substring(0, 120) + "..." : value);

        return ResponseEntity.ok(Map.of(
                "topic", KafkaConstants.ORDERS_EVENTS_TOPIC,
                "dltTopic", KafkaConstants.ORDERS_EVENTS_DLT,
                "key", recordKey,
                "partition", meta.partition(),
                "offset", meta.offset(),
                "expectedReason", "INVALID_JSON"));
    }
}
