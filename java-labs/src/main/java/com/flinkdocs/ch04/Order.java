package com.flinkdocs.ch04;

import java.io.Serializable;

/**
 * 第 04 章 · 订单 POJO。
 */
public class Order implements Serializable {

    public long id;
    public String user;
    public String category;
    public double amount;
    public long timestamp;

    public Order() {
    }

    public Order(long id, String user, String category, double amount, long timestamp) {
        this.id = id;
        this.user = user;
        this.category = category;
        this.amount = amount;
        this.timestamp = timestamp;
    }

    @Override
    public String toString() {
        return "Order{id=" + id + ", user='" + user + "', category='" + category
                + "', amount=" + amount + ", timestamp=" + timestamp + '}';
    }
}
