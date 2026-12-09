package com.example.mq.inventory.api;

import com.example.mq.inventory.simulator.ConsumerFaultSimulator;
import com.example.mq.inventory.simulator.InventorySimulator;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestParam;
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
     * Этап 12: глобальный режим отказа с НОВЫМ значением enum
     * (например, code=BACKORDER): любой резерв → FAILED + InventoryFailed
     * с failureCode=BACKORDER. Проверяет, что добавление значения enum не
     * ломает consumer'ов (backward compatibility).
     */
    @PostMapping("/failure-code")
    public ResponseEntity<Void> failAllWithCode(@RequestParam("code") String code) {
        simulator.failAll(parseFailureCode(code));
        return ResponseEntity.noContent().build();
    }

    /** Этап 12: снять глобальный режим (в т.ч. out-of-stock, т.к. он — частный случай). */
    @DeleteMapping("/failure-code")
    public ResponseEntity<Void> clearFailAllWithCode() {
        simulator.clearFailAll();
        return ResponseEntity.noContent().build();
    }

    /** Этап 12: отказ для одного заказа с конкретной причиной (code=BACKORDER). */
    @PostMapping("/failure-code/{orderId}")
    public ResponseEntity<Void> failWithCode(@PathVariable UUID orderId,
                                             @RequestParam("code") String code) {
        simulator.markFailed(orderId, parseFailureCode(code));
        return ResponseEntity.noContent().build();
    }

    /** Этап 12: снять режим для одного заказа. */
    @DeleteMapping("/failure-code/{orderId}")
    public ResponseEntity<Void> clearFailWithCode(@PathVariable UUID orderId) {
        simulator.clearFailed(orderId);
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

    private static com.example.mq.common.InventoryFailureReason parseFailureCode(String code) {
        try {
            return com.example.mq.common.InventoryFailureReason.valueOf(
                    code.toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException e) {
            throw new NotFoundException("Unknown failure code: " + code
                    + " (expected: " + java.util.Arrays.toString(
                    com.example.mq.common.InventoryFailureReason.values()) + ")");
        }
    }
}
