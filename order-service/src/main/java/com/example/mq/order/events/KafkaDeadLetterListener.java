package com.example.mq.order.events;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

/**
 * ЗАГЛУШКА (ветка learn, P4): наблюдатель за DLT order-service вырезан —
 * вернётся в задаче 14 (DLT: где сообщения, почему туда попали).
 *
 * <p>Эталон (тег reference/v1.0):
 * <pre>git show reference/v1.0:order-service/src/main/java/com/example/mq/order/events/KafkaDeadLetterListener.java</pre>
 *
 * <p>Было в эталоне: два @KafkaListener'а (group orders-group /
 * orders-inventory-group, ack — только после записи лога):
 * payments.events.dlt и inventory.events.dlt — запись ERROR-лога с
 * заголовками DLT (причина, eventId, key) для оператора; бизнес-действия
 * нет (replay — через /internal/dlq, задача 28).
 *
 * <p>Методы сохраняют эталонные сигнатуры; @KafkaListener снят, поэтому
 * container на DLT-топики не поднимается и bean не потребляет сообщения.
 */
@Component
@ConditionalOnProperty(prefix = "app.kafka", name = "enabled", havingValue = "true")
public class KafkaDeadLetterListener {

    /** DLT платежей: payments.events.dlt (producer — payment-service). */
    public void onPaymentsDeadLetter(ConsumerRecord<String, String> record,
                                     Acknowledgment ack) {
        throw new UnsupportedOperationException(
                "задача 14: @KafkaListener на payments.events.dlt — ERROR-лог записей DLT");
    }

    /** DLT инвентаря: inventory.events.dlt (producer — inventory-service). */
    public void onInventoryDeadLetter(ConsumerRecord<String, String> record,
                                      Acknowledgment ack) {
        throw new UnsupportedOperationException(
                "задача 14: @KafkaListener на inventory.events.dlt — ERROR-лог записей DLT");
    }
}
