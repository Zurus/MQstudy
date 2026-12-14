package com.example.mq.common.recovery;

import java.util.Map;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * ЗАГЛУШКА (ветка learn, P4): сводка восстановления GET /internal/recovery
 * вырезана — вернётся в задаче 28 (бён создаёт {@link com.example.mq.common.dlq.KafkaDlqConfig}:
 * RecoveryMetrics + список {@link RecoveryStatusProvider} сервисов + Environment).
 *
 * <p>Эталон (тег reference/v1.0):
 * <pre>git show reference/v1.0:common/src/main/java/com/example/mq/common/recovery/RecoveryController.java</pre>
 *
 * <p>API эталона: GET /internal/recovery — имя сервиса, startedAt/uptime
 * (RecoveryMetrics), размеры DLT (DlqMetrics, если есть) и сводка по
 * компонентам сервиса (RecoveryStatusProvider — например outbox в
 * order-service). Заглушка держит маршрут, бён пока не создаётся.
 */
@RestController
@RequestMapping("/internal/recovery")
public class RecoveryController {

    public RecoveryController() {
        // заглушка: бён пока не создаётся (KafkaDlqConfig, задача 28)
    }

    /** Сводка восстановления: процесс + DLT + компоненты сервиса. */
    @GetMapping
    public Map<String, Object> summary() {
        throw new UnsupportedOperationException(
                "задача 28: GET /internal/recovery — сводка восстановления (uptime, DLT, компоненты)");
    }
}
