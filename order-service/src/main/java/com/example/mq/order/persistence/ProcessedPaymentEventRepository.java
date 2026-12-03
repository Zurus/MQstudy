package com.example.mq.order.persistence;

import com.example.mq.order.domain.ProcessedPaymentEvent;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.UUID;

/**
 * Этап 6 (идемпотентность): маркеры обработанных PaymentCompleted.
 * existsByEventId — «быстрый» путь проверки дубликата; защита от гонки —
 * unique-ограничение на event_id (вставка в одной транзакции с обработкой).
 */
public interface ProcessedPaymentEventRepository
        extends JpaRepository<ProcessedPaymentEvent, UUID> {

    boolean existsByEventId(UUID eventId);
}
