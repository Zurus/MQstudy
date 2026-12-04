package com.example.mq.order.persistence;

import com.example.mq.order.domain.ProcessedSagaEvent;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.UUID;

/**
 * Этап 8 (saga, идемпотентность): маркеры обработанных saga-событий.
 * existsByEventId — «быстрый» путь проверки дубликата; защита от гонки —
 * unique-ограничение на event_id (вставка в одной транзакции с обработкой).
 */
public interface ProcessedSagaEventRepository
        extends JpaRepository<ProcessedSagaEvent, UUID> {

    boolean existsByEventId(UUID eventId);
}
