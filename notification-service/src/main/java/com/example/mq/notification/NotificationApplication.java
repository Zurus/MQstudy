package com.example.mq.notification;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * notification-service (этап 4 — маршрутизация RabbitMQ): «шлёт уведомления»
 * по двум событиям заказа — OrderCreated и OrderPaid.
 *
 * <ul>
 *   <li>consumer: ОДНА очередь {@code notifications.order-events} с ДВУМЯ
 *       binding'ами на TOPIC exchange (order.created, order.paid) — очередь
 *       «полиглотная»: в ней несколько типов событий, тип узнаётся из
 *       заголовка __TypeId__ (Jackson2JsonMessageConverter);</li>
 *   <li>уведомления хранятся в памяти (GET /notifications) — БД для
 *       «уведомления» не нужна, это учебный consumer; delivery —
 *       auto-ack, ошибки логируются и не мешают другим consumer'ам.</li>
 * </ul>
 */
@SpringBootApplication(excludeName = "org.springframework.boot.autoconfigure.kafka.KafkaAdminAutoConfiguration")
public class NotificationApplication {

    public static void main(String[] args) {
        SpringApplication.run(NotificationApplication.class, args);
    }
}
