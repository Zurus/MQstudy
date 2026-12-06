package com.example.mq.notification.events;

import com.example.mq.common.OrderCreatedEvent;
import com.example.mq.common.OrderPaidEvent;
import com.example.mq.common.RabbitConstants;
import com.example.mq.common.metrics.ConsumerMetrics;
import com.example.mq.common.observation.CorrelationContext;
import com.example.mq.notification.service.NotificationLog;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;

/**
 * Consumer «уведомлений» (этап 4): одна очередь ДВУХ типов событий.
 *
 * <p>Очередь {@code notifications.order-events} связана с TOPIC exchange
 * ДВУМЯ binding'ами (order.created и order.paid) — это «полиглотная»
 * очередь: в ней бывают разные типы событий. Тип узнаём по заголовку
 * {@code __TypeId__} (Jackson2JsonMessageConverter кладёт туда полное имя
 * класса) и парсим тело в нужный record.
 *
 * <p>Это наглядный пример, ПОЧЕМУ binding key — не единственное, что
 * различает сообщения: одна и та же очередь, разные события, маршрутизацию
 * сделал exchange, а «кто я» — заголовок.
 *
 * <p>Надёжность упрощена (auto-ack, ошибки логируются и проглатываются):
 * сбой notification-service не должен мешать payment/inventory/audit.
 *
 * <p>Этап 9: correlationId из AMQP-заголовка (fallback — поле JSON) попадает
 * в MDC на время обработки (логи несут [cid:...]); метрики received/
 * processed через ConsumerMetrics (может быть null — упрощённые тесты).
 */
@Component
public class OrderEventListener {

    private static final Logger log = LoggerFactory.getLogger(OrderEventListener.class);

    private final ObjectMapper objectMapper;
    private final NotificationLog notifications;
    /** Этап 9: метрики consumer'а (mq.consumer.*); null — без метрик (тесты). */
    private final ConsumerMetrics consumerMetrics;

    public OrderEventListener(ObjectMapper objectMapper, NotificationLog notifications) {
        this(objectMapper, notifications, null);
    }

    /** Этап 9: конструктор с ConsumerMetrics (инжектится из RabbitConfig). */
    public OrderEventListener(ObjectMapper objectMapper, NotificationLog notifications,
                              ConsumerMetrics consumerMetrics) {
        this.objectMapper = objectMapper;
        this.notifications = notifications;
        this.consumerMetrics = consumerMetrics;
    }

    /**
     * Auto-ack: сообщение ack'ется при доставке. Любая ошибка логируется
     * и не бросается — доставка другим consumer'ам не затрагивается
     * (у каждого своя очередь).
     */
    @RabbitListener(queues = RabbitConstants.NOTIFICATIONS_QUEUE, id = RabbitConstants.NOTIFICATIONS_QUEUE)
    public void onMessage(Message rawMessage) {
        // Этап 9: correlationId в MDC на всё время обработки (finally —
        // обязательно: поток listener'а переиспользуется)
        CorrelationContext.begin(CorrelationContext.fromRabbit(rawMessage));
        if (consumerMetrics != null) {
            consumerMetrics.recordReceived();
        }
        long startNanos = System.nanoTime();
        boolean success = true;
        try {
            handle(rawMessage);
            if (consumerMetrics != null) {
                consumerMetrics.recordProcessed("success");
            }
        } catch (Exception e) {
            success = false;
            log.error("Notification processing FAILED: {} — acked anyway (simplified reliability)",
                    e.getMessage());
            if (consumerMetrics != null) {
                consumerMetrics.recordProcessed("error");
                consumerMetrics.recordError("unexpected");
            }
        } finally {
            if (consumerMetrics != null) {
                consumerMetrics.recordProcessing("Notification",
                        success ? "success" : "error",
                        Duration.ofNanos(System.nanoTime() - startNanos));
            }
            CorrelationContext.end();
        }
    }

    void handle(Message rawMessage) throws Exception {
        String typeId = typeOf(rawMessage);
        log.debug("Message in {}: __TypeId__={}", RabbitConstants.NOTIFICATIONS_QUEUE, typeId);

        if (OrderCreatedEvent.class.getName().equals(typeId)) {
            OrderCreatedEvent event =
                    objectMapper.readValue(rawMessage.getBody(), OrderCreatedEvent.class);
            notifications.add(new NotificationLog.Notification(
                    Instant.now(), "ORDER_CREATED", event.orderId(), event.correlationId()));
            log.info("[NOTIFY] customer={} order {} CREATED, amount={} (correlationId={}) — "
                            + "e.g. email 'Your order is accepted'",
                    event.customerId(), event.orderId(), event.amount(), event.correlationId());
            return;
        }
        if (OrderPaidEvent.class.getName().equals(typeId)) {
            OrderPaidEvent event =
                    objectMapper.readValue(rawMessage.getBody(), OrderPaidEvent.class);
            notifications.add(new NotificationLog.Notification(
                    Instant.now(), "ORDER_PAID", event.orderId(), event.correlationId()));
            log.info("[NOTIFY] order {} PAID, amount={} (correlationId={}) — "
                            + "e.g. email 'Payment received'",
                    event.orderId(), event.amount(), event.correlationId());
            return;
        }
        // Чужое событие (например, PaymentCompleted) в эту очередь не маршрутизируется,
        // но защищаемся явно: логируем и ack'им, не роняя consumer.
        log.warn("Unknown event type in {} (typeId={}) — acked and ignored",
                RabbitConstants.NOTIFICATIONS_QUEUE, typeId);
    }

    /** __TypeId__ ставит Jackson2JsonMessageConverter; для raw-сообщений может отсутствовать. */
    private String typeOf(Message rawMessage) {
        Map<String, Object> headers = rawMessage.getMessageProperties().getHeaders();
        Object typeId = headers.get(RabbitConstants.TYPE_ID_HEADER);
        return typeId == null ? null : typeId.toString();
    }
}
