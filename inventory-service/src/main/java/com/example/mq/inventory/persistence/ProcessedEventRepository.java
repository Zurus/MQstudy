package com.example.mq.inventory.persistence;

import com.example.mq.inventory.domain.ProcessedEvent;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.UUID;

/**
 * Этап 8B: маркеры eventId (таблица processed_events).
 *
 * <p>{@code existsByEventId} — «быстрый путь» дедупликации (типичный случай:
 * redelivery после commit). «Защитный путь» — сам unique-ограничение
 * (PK event_id): в конкурентной гонке два INSERT не проходят одновременно,
 * и проигравший получает unique_violation внутри своей транзакции.
 */
public interface ProcessedEventRepository extends JpaRepository<ProcessedEvent, UUID> {

    boolean existsByEventId(UUID eventId);
}
