package com.example.mq.payment.events;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

/**
 * ЗАГЛУШКА (ветка learn, P4): наблюдатель за DLT payment-service вырезан —
 * вернётся в задаче 14 (DLT: где сообщения, почему туда попали).
 *
 * <p>Эталон (тег reference/v1.0):
 * <pre>git show reference/v1.0:payment-service/src/main/java/com/example/mq/payment/events/KafkaDeadLetterListener.java</pre>
 *
 * <p>Было в эталоне: @KafkaListener на orders.events.dlt (group
 * payments-dlt-group) — запись ERROR-лога с заголовками DLT (причина,
 * eventId, key) для оператора; бизнес-действий нет (replay — через
 * /internal/dlq, задача 28).
 *
 * <p>Метод сохраняет эталонную сигнатуру; @KafkaListener снят.
 */
@Component
@ConditionalOnProperty(prefix = "app.kafka", name = "enabled", havingValue = "true")
public class KafkaDeadLetterListener {

    /** DLT заказов: orders.events.dlt (producer — payment-service pipeline). */
    public void onDeadLetter(ConsumerRecord<String, String> record, Acknowledgment ack) {
        throw new UnsupportedOperationException(
                "задача 14: @KafkaListener на orders.events.dlt — ERROR-лог записей DLT");
    }
}
