package com.example.mq.inventory.simulator;

import com.example.mq.common.InventoryFailureReason;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Симулятор «склада» (учебный, без внешней интеграции) — чтобы можно было
 * детерминированно проверить ветку InventoryFailed:
 *
 * <ul>
 *   <li>POST /internal/simulator/out-of-stock — режим «всё кончилось»:
 *       ЛЮБОЙ резерв → FAILED + InventoryFailed (reason=OUT_OF_STOCK);</li>
 *   <li>DELETE /internal/simulator/out-of-stock — режим снят (всё на складе);</li>
 *   <li>POST /internal/simulator/out-of-stock/{orderId} — «кончился» только
 *       товар конкретного заказа (reason=OUT_OF_STOCK);</li>
 *   <li>этап 12: POST /internal/simulator/failure-code?code=BACKORDER —
 *       глобальный режим с НОВЫМ значением enum (проверка, что добавление
 *       значения enum не ломает consumer'ов);</li>
 *   <li>этап 12: POST /internal/simulator/failure-code/{orderId}?code=BACKORDER —
 *       тот же режим для одного заказа; DELETE снимает режим.</li>
 * </ul>
 */
@Component
public class InventorySimulator {

    private static final Logger log = LoggerFactory.getLogger(InventorySimulator.class);

    /** Глобальный режим: причина отказа для ЛЮБОГО заказа (null — режима нет). */
    private volatile InventoryFailureReason failAllReason = null;
    /** Режимы на конкретный заказ: orderId -> причина отказа. */
    private final Map<UUID, InventoryFailureReason> failedOrders = new ConcurrentHashMap<>();

    /**
     * Причина отказа резерва для заказа (null — всё на складе, резерв
     * пройдёт успешно). С этапом 12 — не boolean, а значение словаря
     * {@link InventoryFailureReason} (enum в JSON Schema InventoryFailed).
     */
    public InventoryFailureReason failureCode(UUID orderId) {
        InventoryFailureReason global = failAllReason;
        if (global != null) {
            return global;
        }
        return failedOrders.get(orderId);
    }

    /** Совместимость со старыми вызовами (в т.ч. тестах): есть ли отказ? */
    public boolean outOfStock(UUID orderId) {
        return failureCode(orderId) != null;
    }

    /** Глобальный режим «всё кончилось» (reason=OUT_OF_STOCK, исторический). */
    public void failAll() {
        failAll(InventoryFailureReason.OUT_OF_STOCK);
    }

    /** Этап 12: глобальный режим с конкретной причиной (enum). */
    public void failAll(InventoryFailureReason reason) {
        this.failAllReason = reason;
        log.warn("Simulator: ALL reservations will fail with reason={}", reason);
    }

    public void clearFailAll() {
        this.failAllReason = null;
        log.info("Simulator: fail-all mode CLEARED");
    }

    /** «Кончился» только товар конкретного заказа (reason=OUT_OF_STOCK). */
    public void markOutOfStock(UUID orderId) {
        markFailed(orderId, InventoryFailureReason.OUT_OF_STOCK);
    }

    /** Этап 12: отказ для конкретного заказа с конкретной причиной (enum). */
    public void markFailed(UUID orderId, InventoryFailureReason reason) {
        failedOrders.put(orderId, reason);
        log.warn("Simulator: order {} will fail reservation with reason={}", orderId, reason);
    }

    /** Этап 12: снять режим для конкретного заказа. */
    public void clearFailed(UUID orderId) {
        failedOrders.remove(orderId);
        log.info("Simulator: order {} failure mode CLEARED", orderId);
    }

    public Set<UUID> getOutOfStockOrders() {
        return Set.copyOf(failedOrders.keySet());
    }
}
