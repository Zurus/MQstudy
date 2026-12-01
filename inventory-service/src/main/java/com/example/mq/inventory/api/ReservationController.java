package com.example.mq.inventory.api;

import com.example.mq.inventory.domain.Reservation;
import com.example.mq.inventory.service.InventoryService;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.UUID;

/**
 * API inventory-service (этап 4): просмотр резервов по orderId.
 */
@RestController
@RequestMapping("/reservations")
public class ReservationController {

    private final InventoryService inventoryService;

    public ReservationController(InventoryService inventoryService) {
        this.inventoryService = inventoryService;
    }

    @GetMapping("/{orderId}")
    public ReservationResponse get(@PathVariable UUID orderId) {
        Reservation reservation = inventoryService.getReservation(orderId);
        return ReservationResponse.from(reservation);
    }
}
