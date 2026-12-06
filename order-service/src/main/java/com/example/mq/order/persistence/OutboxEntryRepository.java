package com.example.mq.order.persistence;

import com.example.mq.order.outbox.OutboxEntry;
import com.example.mq.order.outbox.OutboxStatus;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.Instant;
import java.util.List;

public interface OutboxEntryRepository extends JpaRepository<OutboxEntry, Long> {

    /**
     * Этап 7: записи, которые relay может публиковать прямо сейчас:
     * PENDING и (next_retry_at пуст или уже наступил). Порядок — по id
     * (хронологический: identity): relay публикует события в том порядке,
     * в котором они произошли (порядок одного заказа сохраняется).
     */
    @Query("""
            select e from OutboxEntry e
            where e.status = com.example.mq.order.outbox.OutboxStatus.PENDING
              and (e.nextRetryAt is null or e.nextRetryAt <= :now)
            order by e.id asc
            """)
    List<OutboxEntry> findPublishable(@Param("now") Instant now, Pageable pageable);

    /** Сколько записей по агрегату (инспекция в тестах/операции). */
    long countByAggregateId(java.util.UUID aggregateId);

    /** Записи агрегата в хронологическом порядке (инспекция). */
    @Query("select e from OutboxEntry e where e.aggregateId = :aggregateId order by e.id asc")
    List<OutboxEntry> findByAggregateIdInOrder(@Param("aggregateId") java.util.UUID aggregateId);

    /**
     * Этап 8F: необработанные записи (PENDING + FAILED) в хронологическом
     * порядке — для replayer'а (replay «всех») и инспекции
     * (GET /internal/outbox/records).
     */
    @Query("""
            select e from OutboxEntry e
            where e.status in (com.example.mq.order.outbox.OutboxStatus.PENDING,
                               com.example.mq.order.outbox.OutboxStatus.FAILED)
            order by e.id asc
            """)
    List<OutboxEntry> findUnprocessed(Pageable pageable);

    /** Этап 8F: сколько записей в заданном статусе (gauge'и recovery-метрик). */
    long countByStatus(OutboxStatus status);

    /** Этап 8F: когда создана самая старая PENDING-запись (визуализация «как долго копится»). */
    @Query("select min(e.createdAt) from OutboxEntry e "
            + "where e.status = com.example.mq.order.outbox.OutboxStatus.PENDING")
    java.time.Instant findOldestPendingCreatedAt();
}
