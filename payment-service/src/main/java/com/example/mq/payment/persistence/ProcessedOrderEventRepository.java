package com.example.mq.payment.persistence;

import com.example.mq.payment.domain.ProcessedOrderEvent;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.UUID;

/**
 * Этап 6 (идемпотентность): маркеры обработанных OrderCreated.
 * existsByEventId — «быстрый» путь проверки дубликата; защита от гонки —
 * unique-ограничение на event_id (вставка в одной транзакции с обработкой).
 */
public interface ProcessedOrderEventRepository
        extends JpaRepository<ProcessedOrderEvent, UUID> {

    boolean existsByEventId(UUID eventId);
}
