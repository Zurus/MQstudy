package com.example.mq.order.events;

import com.example.mq.common.KafkaConstants;
import com.example.mq.common.observation.CorrelationContext;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;

/**
 * Подслушивает DLT-топики order-service:
 * <ul>
 *   <li>{@code payments.events.dlt} (этап 5): мёртвые PaymentCompleted /
 *       PaymentRefunded;</li>
 *   <li>{@code inventory.events.dlt} (этап 8): мёртвые InventoryReserved /
 *       InventoryFailed.</li>
 * </ul>
 * Логирование (аналог DeadLetterListener из RabbitMQ-этапа 3): сообщения
 * сюда не возвращаются — DLT конечная точка (нет бесконечного retry).
 */
@Component
@ConditionalOnProperty(prefix = "app.kafka", name = "enabled", havingValue = "true")
public class KafkaDeadLetterListener {

    private static final Logger log = LoggerFactory.getLogger(KafkaDeadLetterListener.class);

    @KafkaListener(topics = KafkaConstants.PAYMENTS_EVENTS_DLT,
            groupId = "orders-dlt-group",
            containerFactory = "kafkaListenerContainerFactory")
    public void onPaymentsDeadLetter(ConsumerRecord<String, String> record, Acknowledgment ack) {
        // Этап 9: correlationId в MDC — строка DLQ-лога получает [cid:...]
        CorrelationContext.begin(CorrelationContext.fromKafka(record.headers(), record.value()));
        try {
            log.error("Kafka DLT: dead payment event in {} (key={}, source={}, reason={}): {}",
                    record.topic(), record.key(),
                    header(record, KafkaConstants.DL_SOURCE_TOPIC_HEADER),
                    header(record, KafkaConstants.DL_REASON_HEADER),
                    record.value());
            ack.acknowledge();
        } finally {
            CorrelationContext.end();
        }
    }

    /** Этап 8: мёртвые saga-события инвентаря. */
    @KafkaListener(topics = KafkaConstants.INVENTORY_EVENTS_DLT,
            groupId = KafkaConstants.INVENTORY_DLT_ORDER_GROUP,
            containerFactory = "kafkaListenerContainerFactory")
    public void onInventoryDeadLetter(ConsumerRecord<String, String> record, Acknowledgment ack) {
        CorrelationContext.begin(CorrelationContext.fromKafka(record.headers(), record.value()));
        try {
            log.error("Kafka DLT: dead inventory event in {} (key={}, source={}, reason={}): {}",
                    record.topic(), record.key(),
                    header(record, KafkaConstants.DL_SOURCE_TOPIC_HEADER),
                    header(record, KafkaConstants.DL_REASON_HEADER),
                    record.value());
            ack.acknowledge();
        } finally {
            CorrelationContext.end();
        }
    }

    private static String header(ConsumerRecord<String, String> record, String name) {
        Header header = record.headers().lastHeader(name);
        return header == null ? null : new String(header.value(), StandardCharsets.UTF_8);
    }
}
