package com.example.mq.payment.events;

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
 * Подслушивает DLT {@code orders.events.dlt} (этап 5) — логирование
 * мёртвых сообщений (аналог DeadLetterListener из RabbitMQ-этапа 3:
 * DLT читается человеком, авто-переработки нет).
 */
@Component
@ConditionalOnProperty(prefix = "app.kafka", name = "enabled", havingValue = "true")
public class KafkaDeadLetterListener {

    private static final Logger log = LoggerFactory.getLogger(KafkaDeadLetterListener.class);

    @KafkaListener(topics = KafkaConstants.ORDERS_EVENTS_DLT,
            groupId = "payments-dlt-group",
            containerFactory = "kafkaListenerContainerFactory")
    public void onDeadLetter(ConsumerRecord<String, String> record, Acknowledgment ack) {
        // Этап 9: correlationId в MDC — строка DLQ-лога получает [cid:...]
        CorrelationContext.begin(CorrelationContext.fromKafka(record.headers(), record.value()));
        try {
            log.error("Kafka DLT: dead OrderCreated in {} (key={}, source={}, reason={}): {}",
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
