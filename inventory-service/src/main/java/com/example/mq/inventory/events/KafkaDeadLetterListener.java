package com.example.mq.inventory.events;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

/**
 * ЗАГЛУШКА (ветка learn, P4): наблюдатель за DLT inventory-service вырезан —
 * вернётся в задаче 14 (DLT: где сообщения, почему туда попали).
 *
 * <p>Эталон (тег reference/v1.0):
 * <pre>git show reference/v1.0:inventory-service/src/main/java/com/example/mq/inventory/events/KafkaDeadLetterListener.java</pre>
 *
 * <p>Было в эталоне: @KafkaListener на payments.events.dlt (group
 * inventory-dlt-group) — запись ERROR-лога с заголовками DLT (причина,
 * eventId, key) для оператора; бизнес-действий нет (replay — через
 * /internal/dlq, задача 28).
 *
 * <p>Метод сохраняет эталонную сигнатуру; @KafkaListener снят.
 */
@Component
@ConditionalOnProperty(prefix = "app.kafka", name = "enabled", havingValue = "true")
public class KafkaDeadLetterListener {

    /** DLT платежей: payments.events.dlt (producer — inventory-service pipeline). */
    public void onDeadLetter(ConsumerRecord<String, String> record, Acknowledgment ack) {
        throw new UnsupportedOperationException(
                "задача 14: @KafkaListener на payments.events.dlt — ERROR-лог записей DLT");
    }
}
