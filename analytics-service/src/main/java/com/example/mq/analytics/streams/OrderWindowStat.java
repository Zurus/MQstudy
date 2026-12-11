package com.example.mq.analytics.streams;

/**
 * Оконный агрегат (value outgoing-топика analytics.order.windows;
 * key = productId). Считается TimeWindows.size+grace: сколько заказов
 * на товар создано в окне [startMs, endMs) по event time.
 */
public class OrderWindowStat {

    private String productId;
    private long startMs;
    private long endMs;
    private long orderCount;

    public OrderWindowStat() {
    }

    public OrderWindowStat(String productId, long startMs, long endMs, long orderCount) {
        this.productId = productId;
        this.startMs = startMs;
        this.endMs = endMs;
        this.orderCount = orderCount;
    }

    public String getProductId() {
        return productId;
    }

    public void setProductId(String productId) {
        this.productId = productId;
    }

    public long getStartMs() {
        return startMs;
    }

    public void setStartMs(long startMs) {
        this.startMs = startMs;
    }

    public long getEndMs() {
        return endMs;
    }

    public void setEndMs(long endMs) {
        this.endMs = endMs;
    }

    public long getOrderCount() {
        return orderCount;
    }

    public void setOrderCount(long orderCount) {
        this.orderCount = orderCount;
    }

    @Override
    public String toString() {
        return "OrderWindowStat{product=" + productId + ", [" + startMs + ", " + endMs
                + "), orders=" + orderCount + "}";
    }
}
