package com.flinkdocs.ch11;

import java.io.Serializable;

/**
 * 第 11 章 · 交易事件 POJO。
 */
public class Transaction implements Serializable {

    public String txId;
    public String user;
    public double amount;
    public long timestamp;

    public Transaction() {
    }

    public Transaction(String txId, String user, double amount, long timestamp) {
        this.txId = txId;
        this.user = user;
        this.amount = amount;
        this.timestamp = timestamp;
    }

    @Override
    public String toString() {
        return "Transaction{txId='" + txId + "', user='" + user + "', amount=" + amount + '}';
    }
}
