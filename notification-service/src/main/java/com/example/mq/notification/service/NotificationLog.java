package com.example.mq.notification.service;

import java.time.Instant;
import java.util.ArrayDeque;
import java.util.Collections;
import java.util.Deque;
import java.util.List;
import java.util.UUID;

import org.springframework.stereotype.Component;

/**
 * «Уведомления» в памяти (учебный consumer без БД): последние
 * {@value #MAX} уведомлений, доступные через GET /notifications.
 * kind: ORDER_CREATED / ORDER_PAID.
 */
@Component
public class NotificationLog {

    public static final int MAX = 1000;

    public record Notification(Instant at, String kind, UUID orderId, String correlationId) {
    }

    private final Deque<Notification> items = new ArrayDeque<>();

    public synchronized void add(Notification notification) {
        items.addLast(notification);
        while (items.size() > MAX) {
            items.removeFirst();
        }
    }

    public synchronized List<Notification> all() {
        return Collections.unmodifiableList(List.copyOf(items));
    }
}
