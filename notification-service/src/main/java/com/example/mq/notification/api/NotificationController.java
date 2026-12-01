package com.example.mq.notification.api;

import com.example.mq.notification.service.NotificationLog;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

/**
 * API notification-service (этап 4): последние «уведомления» (в памяти).
 */
@RestController
@RequestMapping("/notifications")
public class NotificationController {

    private final NotificationLog notifications;

    public NotificationController(NotificationLog notifications) {
        this.notifications = notifications;
    }

    @GetMapping
    public List<NotificationLog.Notification> list() {
        return notifications.all();
    }
}
