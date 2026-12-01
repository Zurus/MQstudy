package com.example.mq.inventory.simulator;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Симулятор «склада» (учебный, без внешней интеграции) — чтобы можно было
 * детерминированно проверить ветку InventoryFailed:
 *
 * <ul>
 *   <li>POST /internal/simulator/out-of-stock — режим «всё кончилось»:
 *       ЛЮБОЙ резерв → FAILED + InventoryFailed;</li>
 *   <li>DELETE /internal/simulator/out-of-stock — режим снят (всё на складе);</li>
 *   <li>POST /internal/simulator/out-of-stock/{orderId} — «кончился» только
 *       товар конкретного заказа.</li>
 * </ul>
 */
@Component
public class InventorySimulator {

    private static final Logger log = LoggerFactory.getLogger(InventorySimulator.class);

    private final Set<UUID> outOfStockOrders = ConcurrentHashMap.newKeySet();
    private volatile boolean failAll = false;

    public boolean outOfStock(UUID orderId) {
        return failAll || outOfStockOrders.contains(orderId);
    }

    public void failAll() {
        this.failAll = true;
        log.warn("Simulator: OUT-OF-STOCK for ALL orders");
    }

    public void clearFailAll() {
        this.failAll = false;
        log.info("Simulator: fail-all mode CLEARED");
    }

    public void markOutOfStock(UUID orderId) {
        outOfStockOrders.add(orderId);
        log.warn("Simulator: order {} is OUT OF STOCK", orderId);
    }

    public Set<UUID> getOutOfStockOrders() {
        return Set.copyOf(outOfStockOrders);
    }
}
