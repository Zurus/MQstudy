package com.example.mq.inventory.events;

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
 * Подслушивает DLT {@code payments.events.dlt} (этап 8) — логирование
 * мёртвых сообщений (аналог DeadLetterListener из RabbitMQ-этапа 3:
 * DLT читается человеком, авто-переработки нет).
 *
 * <p>Туда попадают PaymentCompleted, которые inventory-service не смог
 * обработать после исчерпания bounded retry (например, БД лежала дольше
 * всех попыток) — saga этого заказа «зависла»: вручную посмотреть,
 * исправить и перепроверить.
 */
@Component
@ConditionalOnProperty(prefix = "app.kafka", name = "enabled", havingValue = "true")
public class KafkaDeadLetterListener {

    private static final Logger log = LoggerFactory.getLogger(KafkaDeadLetterListener.class);

    @KafkaListener(topics = KafkaConstants.PAYMENTS_EVENTS_DLT,
            groupId = KafkaConstants.PAYMENTS_DLT_INVENTORY_GROUP,
            containerFactory = "kafkaListenerContainerFactory")
    public void onDeadLetter(ConsumerRecord<String, String> record, Acknowledgment ack) {
        // Этап 9: correlationId в MDC — строка DLQ-лога получает [cid:...]
        CorrelationContext.begin(CorrelationContext.fromKafka(record.headers(), record.value()));
        try {
            log.error("Kafka DLT: dead PaymentCompleted in {} (key={}, source={}, reason={}): {}",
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
