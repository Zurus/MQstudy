package com.example.mq.analytics.streams;

import java.math.BigDecimal;

/**
 * Итоговая статистика по товару (value state store product-stats-final
 * и outgoing-топика analytics.product.stats; key = productId).
 *
 * <p>Собирается двумя KTable-join'ами:
 * orderCounts + paidTotal -> product-stats, затем + paidCount -> final.
 *
 * <p>Правила «без смаза при replay»: все поля — count/sum, т.е.
 * асоциативные и коммутативные агрегаты. Пересчёт с нуля (replay)
 * даёт тот же результат; дубль-доставка при at-least-once без EOS
 * смазал бы sum — поэтому guarantee здесь exactly_once_v2.
 */
public class ProductStats {

    private String productId;
    private long orderCount;
    private long paidCount;
    private BigDecimal paidTotal = BigDecimal.ZERO;

    public ProductStats() {
    }

    public ProductStats(String productId, long orderCount, long paidCount,
                        BigDecimal paidTotal, Long lastEventTimeMs) {
        this.productId = productId;
        this.orderCount = orderCount;
        this.paidCount = paidCount;
        this.paidTotal = paidTotal == null ? BigDecimal.ZERO : paidTotal;
    }

    /** productId из ключа (в join-результате ключ не попадает в value). */
    public ProductStats withProductId(String productId) {
        this.productId = productId;
        return this;
    }

    public String getProductId() {
        return productId;
    }

    public void setProductId(String productId) {
        this.productId = productId;
    }

    public long getOrderCount() {
        return orderCount;
    }

    public void setOrderCount(long orderCount) {
        this.orderCount = orderCount;
    }

    public long getPaidCount() {
        return paidCount;
    }

    public void setPaidCount(long paidCount) {
        this.paidCount = paidCount;
    }

    public BigDecimal getPaidTotal() {
        return paidTotal;
    }

    public void setPaidTotal(BigDecimal paidTotal) {
        this.paidTotal = paidTotal;
    }

    @Override
    public String toString() {
        return "ProductStats{product=" + productId + ", orders=" + orderCount
                + ", paid=" + paidCount + ", paidTotal=" + paidTotal + "}";
    }
}
