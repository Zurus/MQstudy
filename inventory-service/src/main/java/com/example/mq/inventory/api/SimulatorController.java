package com.example.mq.inventory.api;

import com.example.mq.inventory.simulator.InventorySimulator;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.UUID;

/**
 * Управление симулятором «склада» (для демонстрации ветки InventoryFailed):
 *
 * <ul>
 *   <li>POST   /internal/simulator/out-of-stock        — ВСЕ заказы → FAILED;</li>
 *   <li>DELETE /internal/simulator/out-of-stock        — режим снят;</li>
 *   <li>POST   /internal/simulator/out-of-stock/{orderId} — только один заказ.</li>
 * </ul>
 */
@RestController
@RequestMapping("/internal/simulator")
public class SimulatorController {

    private final InventorySimulator simulator;

    public SimulatorController(InventorySimulator simulator) {
        this.simulator = simulator;
    }

    @PostMapping("/out-of-stock")
    public ResponseEntity<Void> failAll() {
        simulator.failAll();
        return ResponseEntity.noContent().build();
    }

    @DeleteMapping("/out-of-stock")
    public ResponseEntity<Void> clearFailAll() {
        simulator.clearFailAll();
        return ResponseEntity.noContent().build();
    }

    @PostMapping("/out-of-stock/{orderId}")
    public ResponseEntity<Void> outOfStock(@PathVariable UUID orderId) {
        simulator.markOutOfStock(orderId);
        return ResponseEntity.noContent().build();
    }
}
