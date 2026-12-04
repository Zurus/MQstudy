package com.example.mq.audit;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * audit-service (этап 4 — маршрутизация RabbitMQ): хранит копию ВСЕХ
 * событий проекта.
 *
 * <ul>
 *   <li>consumer: очередь {@code audit.events}, связанная с FANOUT exchange
 *       ({@code orders.fanout}) — routing key игнорируется, каждое событие
 *       (OrderCreated, OrderPaid, OrderCancelled, PaymentCompleted,
 *       InventoryReserved, InventoryFailed) попадает в audit.events;</li>
 *   <li>каждое сообщение сохраняется в PostgreSQL (таблица audit_entries:
 *       тип, eventId, correlationId, тело JSON, время получения);</li>
 *   <li>API: GET /audits — просмотр журнала.</li>
 * </ul>
 */
@SpringBootApplication(excludeName = "org.springframework.boot.autoconfigure.kafka.KafkaAdminAutoConfiguration")
public class AuditApplication {

    public static void main(String[] args) {
        SpringApplication.run(AuditApplication.class, args);
    }
}
