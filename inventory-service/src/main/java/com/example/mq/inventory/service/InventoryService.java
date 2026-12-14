package com.example.mq.inventory.service;

import com.example.mq.common.OrderCreatedEvent;
import com.example.mq.inventory.api.NotFoundException;
import com.example.mq.inventory.domain.Reservation;
import com.example.mq.inventory.persistence.ReservationRepository;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.UUID;

/**
 * ЗАГЛУШКА (ветка learn, P5): логика резерва вырезана (задачи 03, 19).
 *
 * <p>Эталон (резерв по OrderCreated / PaymentCompleted + публикация
 * InventoryReserved/InventoryFailed, тег reference/v1.0):
 * <pre>
 *   git show reference/v1.0:inventory-service/src/main/java/com/example/mq/inventory/service/InventoryService.java
 * </pre>
 *
 * <p>Скелет сохранён: таблица reservations (миграция на месте, пуста до
 * задач 03/19) и REST-чтение {@link #getReservation} (ReservationController).
 */
@Service
public class InventoryService {

    private final ReservationRepository reservations;

    public InventoryService(ReservationRepository reservations) {
        this.reservations = reservations;
    }

    /**
     * ЗАГЛУШКА (ветка learn, P5): базовый резерв по OrderCreated вырезан.
     */
    @Transactional
    public void processOrderCreated(OrderCreatedEvent event) {
        throw new UnsupportedOperationException(
                "задача 03: обработка OrderCreated (Rabbit) — резерв товара по orderId "
                        + "(запись reservations) + публикация InventoryReserved/InventoryFailed; "
                        + "повтор OrderCreated — no-op (нет второго резерва)");
    }

    /**
     * ЗАГЛУШКА (ветка learn, P5): saga-резерв по PaymentCompleted вырезан.
     */
    @Transactional
    public void processPaymentCompleted(UUID eventId, UUID orderId, String productId,
                                        Integer quantity, String correlationId) {
        throw new UnsupportedOperationException(
                "задача 19: saga — резерв товара по PaymentCompleted (productId/quantity, "
                        + "движение остатка, @Version) + InventoryReserved/InventoryFailed; "
                        + "идемпотентность eventId — задача 15");
    }

    /** REST-чтение резерва (ReservationController) — базовое, сохраняется. */
    @Transactional(readOnly = true)
    public Reservation getReservation(UUID orderId) {
        return reservations.findById(orderId)
                .orElseThrow(() -> new NotFoundException("Reservation not found: " + orderId));
    }
}
