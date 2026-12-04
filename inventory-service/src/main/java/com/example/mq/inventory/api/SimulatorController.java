package com.example.mq.inventory.api;

import com.example.mq.inventory.simulator.ConsumerFaultSimulator;
import com.example.mq.inventory.simulator.InventorySimulator;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

import java.util.Locale;
import java.util.UUID;

/**
 * Управление симуляторами inventory-service:
 *
 * <ul>
 *   <li>POST   /internal/simulator/out-of-stock        — ВСЕ заказы → FAILED;</li>
 *   <li>DELETE /internal/simulator/out-of-stock        — режим снят;</li>
 *   <li>POST   /internal/simulator/out-of-stock/{orderId} — только один заказ;</li>
 *   <li>POST/DELETE /internal/simulator/fault/{before-marker|after-marker} —
 *       one-shot «краш» внутри транзакции обработки (этап 8B, идемпотентность).</li>
 * </ul>
 */
@RestController
@RequestMapping("/internal/simulator")
public class SimulatorController {

    private final InventorySimulator simulator;
    private final ConsumerFaultSimulator faultSimulator;

    public SimulatorController(InventorySimulator simulator, ConsumerFaultSimulator faultSimulator) {
        this.simulator = simulator;
        this.faultSimulator = faultSimulator;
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

    /**
     * Этап 8B: один разовый сбой обработки события ВНУТРИ транзакции
     * (между проверкой и записью маркера / между маркером и бизнес-операцией).
     * Транзакция откатится целиком — redelivery повторит обработку с нуля
     * (сбой не ломает идемпотентность). Аналог хука этапа 6 в order/payment.
     */
    @PostMapping("/fault/{point}")
    @ResponseStatus(org.springframework.http.HttpStatus.NO_CONTENT)
    public void armFault(@PathVariable String point) {
        faultSimulator.arm(parseFaultPoint(point));
    }

    @DeleteMapping("/fault/{point}")
    @ResponseStatus(org.springframework.http.HttpStatus.NO_CONTENT)
    public void disarmFault(@PathVariable String point) {
        faultSimulator.disarm(parseFaultPoint(point));
    }

    private static ConsumerFaultSimulator.FaultPoint parseFaultPoint(String point) {
        try {
            return ConsumerFaultSimulator.FaultPoint.valueOf(
                    point.toUpperCase(Locale.ROOT).replace('-', '_'));
        } catch (IllegalArgumentException e) {
            throw new NotFoundException("Unknown fault point: " + point
                    + " (expected: before-marker, after-marker)");
        }
    }
}
