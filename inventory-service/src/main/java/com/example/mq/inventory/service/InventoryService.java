package com.example.mq.inventory.service;

import com.example.mq.common.InventoryFailedEvent;
import com.example.mq.common.InventoryReservedEvent;
import com.example.mq.common.OrderCreatedEvent;
import com.example.mq.inventory.api.NotFoundException;
import com.example.mq.inventory.domain.Reservation;
import com.example.mq.inventory.events.InventoryEventPublisher;
import com.example.mq.inventory.persistence.ReservationRepository;
import com.example.mq.inventory.simulator.InventorySimulator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.UUID;

/**
 * Логика резерва товара (этап 4): одна OrderCreated — одна запись
 * reservations + событие результата (InventoryReserved/InventoryFailed).
 */
@Service
public class InventoryService {

    private static final Logger log = LoggerFactory.getLogger(InventoryService.class);

    private final ReservationRepository reservations;
    private final InventorySimulator simulator;
    private final InventoryEventPublisher eventPublisher;

    public InventoryService(ReservationRepository reservations,
                            InventorySimulator simulator,
                            InventoryEventPublisher eventPublisher) {
        this.reservations = reservations;
        this.simulator = simulator;
        this.eventPublisher = eventPublisher;
    }

    /**
     * Резервирование по OrderCreated:
     * <ul>
     *   <li>резерв уже есть (дубль события) — no-op, дубль события нет;</li>
     *   <li>товара нет (симулятор) — FAILED + InventoryFailed;</li>
     *   <li>иначе — RESERVED + InventoryReserved.</li>
     * </ul>
     */
    @Transactional
    public void processOrderCreated(OrderCreatedEvent event) throws Exception {
        if (reservations.existsById(event.orderId())) {
            log.info("Order {} already has a reservation — duplicate OrderCreated ignored "
                    + "(eventId={}, correlationId={})", event.orderId(), event.eventId(),
                    event.correlationId());
            return;
        }

        if (simulator.outOfStock(event.orderId())) {
            reservations.save(Reservation.failed(event.orderId(),
                    "out of stock (simulator)", event.correlationId()));
            eventPublisher.publishInventoryFailed(InventoryFailedEvent.forOrder(
                    event.orderId(), "out of stock (simulator)", event.correlationId()));
            log.info("Order {} reservation FAILED: out of stock (correlationId={})",
                    event.orderId(), event.correlationId());
            return;
        }

        reservations.save(Reservation.reserved(event.orderId(), event.correlationId()));
        eventPublisher.publishInventoryReserved(InventoryReservedEvent.forOrder(
                event.orderId(), event.correlationId()));
        log.info("Order {} inventory RESERVED (correlationId={})",
                event.orderId(), event.correlationId());
    }

    public Reservation getReservation(UUID orderId) {
        return reservations.findById(orderId)
                .orElseThrow(() -> new NotFoundException("Reservation not found: " + orderId));
    }
}
