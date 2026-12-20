package com.flinkdocs.ch11;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.cep.CEP;
import org.apache.flink.cep.PatternStream;
import org.apache.flink.cep.pattern.Pattern;
import org.apache.flink.cep.pattern.conditions.SimpleCondition;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * 第 11 章 · Flink CEP 示例：同一用户 1 分钟内连续 3 笔大额交易（> 1000）触发风控告警。
 *
 * <p>运行：mvn -q compile exec:exec -Dexec.mainClass=com.flinkdocs.ch11.CepFraudJob
 */
public class CepFraudJob {

    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        DataStream<Transaction> transactions = env.fromData(
                new Transaction("tx-1", "alice", 1500.0, 1_000L),
                new Transaction("tx-2", "alice", 200.0, 2_000L),
                new Transaction("tx-3", "alice", 2200.0, 3_000L),
                new Transaction("tx-4", "alice", 3000.0, 4_000L),
                new Transaction("tx-5", "bob", 500.0, 5_000L),
                new Transaction("tx-6", "bob", 600.0, 6_000L),
                new Transaction("tx-7", "bob", 700.0, 7_000L));

        detectFraud(transactions).print("fraud-alert");

        env.execute("CepFraudJob");
    }

    /**
     * 定义模式：连续（允许中间穿插非大额事件）3 笔大额交易，时间跨度 1 分钟内。
     * followedBy 表示宽松连续（非严格相邻），consecutive() 可改为严格连续。
     */
    public static DataStream<String> detectFraud(DataStream<Transaction> transactions) {
        Pattern<Transaction, ?> pattern = Pattern.<Transaction>begin("first")
                .where(new SimpleCondition<Transaction>() {
                    @Override
                    public boolean filter(Transaction tx) {
                        return tx.amount > 1000;
                    }
                })
                .followedBy("second")
                .where(new SimpleCondition<Transaction>() {
                    @Override
                    public boolean filter(Transaction tx) {
                        return tx.amount > 1000;
                    }
                })
                .followedBy("third")
                .where(new SimpleCondition<Transaction>() {
                    @Override
                    public boolean filter(Transaction tx) {
                        return tx.amount > 1000;
                    }
                })
                .within(Duration.ofMinutes(1));

        // CEP 基于事件时间工作：先提取事件时间戳并生成 Watermark
        DataStream<Transaction> timed = transactions.assignTimestampsAndWatermarks(
                WatermarkStrategy.<Transaction>forMonotonousTimestamps()
                        .withTimestampAssigner((tx, recordTimestamp) -> tx.timestamp));

        PatternStream<Transaction> patternStream = CEP.pattern(
                timed.keyBy(tx -> tx.user), pattern);

        return patternStream.select((Map<String, List<Transaction>> matched) -> {
            List<Transaction> all = new ArrayList<>();
            all.addAll(matched.get("first"));
            all.addAll(matched.get("second"));
            all.addAll(matched.get("third"));
            Transaction first = all.get(0);
            double total = all.stream().mapToDouble(tx -> tx.amount).sum();
            return String.format("风控告警: 用户 %s 在 1 分钟内连续 %d 笔大额交易，总金额 %.2f，首笔=%s",
                    first.user, all.size(), total, first.txId);
        });
    }
}
