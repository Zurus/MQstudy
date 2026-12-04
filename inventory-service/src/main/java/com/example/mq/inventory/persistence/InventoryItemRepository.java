package com.example.mq.inventory.persistence;

import com.example.mq.inventory.domain.InventoryItem;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.Optional;

/**
 * Этап 8 (saga): товары на складе.
 */
public interface InventoryItemRepository extends JpaRepository<InventoryItem, String> {

    Optional<InventoryItem> findByProductId(String productId);
}
