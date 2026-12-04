package com.example.mq.inventory.domain;

/**
 * Статусы резерва товара (этап 4, расширено в этапе 8).
 *
 * <ul>
 *   <li>RESERVED — товар зарезервирован (available уменьшено, reserved
 *       увеличено);</li>
 *   <li>FAILED — «товара нет» (non-retryable, повтор бессмыслен),
 *       причина — в reason;</li>
 *   <li>RELEASED — этап 8: резерв снят (товар возвращён в available).</li>
 * </ul>
 */
public enum ReservationStatus {
    RESERVED,
    RELEASED,
    FAILED
}
