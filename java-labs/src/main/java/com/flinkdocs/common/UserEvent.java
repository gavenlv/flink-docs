package com.flinkdocs.common;

import java.io.Serializable;

/**
 * 公共事件模型：用户行为 / 交易事件。
 * 作为 POJO 使用时需满足：public 类、无参构造、字段可访问（public 或 getter/setter）。
 */
public class UserEvent implements Serializable {

    public String user;
    public String action;
    public double amount;
    public long timestamp;

    public UserEvent() {
    }

    public UserEvent(String user, String action, double amount, long timestamp) {
        this.user = user;
        this.action = action;
        this.amount = amount;
        this.timestamp = timestamp;
    }

    @Override
    public String toString() {
        return "UserEvent{user='" + user + "', action='" + action + "', amount=" + amount
                + ", timestamp=" + timestamp + '}';
    }
}
