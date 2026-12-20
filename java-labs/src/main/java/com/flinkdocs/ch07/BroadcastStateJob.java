package com.flinkdocs.ch07;

import com.flinkdocs.common.UserEvent;
import org.apache.flink.api.common.state.BroadcastState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ReadOnlyBroadcastState;
import org.apache.flink.streaming.api.datastream.BroadcastStream;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.co.KeyedBroadcastProcessFunction;
import org.apache.flink.util.Collector;

import java.io.Serializable;

/**
 * 第 07 章 · Broadcast State 示例：动态规则流广播到事件流，实现实时金额阈值告警。
 *
 * <p>运行：mvn -q compile exec:exec -Dexec.mainClass=com.flinkdocs.ch07.BroadcastStateJob
 */
public class BroadcastStateJob {

    /** 规则：action -> 阈值 */
    public static class Rule implements Serializable {
        public String action;
        public double threshold;

        public Rule() {
        }

        public Rule(String action, double threshold) {
            this.action = action;
            this.threshold = threshold;
        }
    }

    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        DataStream<UserEvent> events = env.fromData(
                new UserEvent("alice", "pay", 500.0, 1_000L),
                new UserEvent("bob", "pay", 200.0, 2_000L),
                new UserEvent("carol", "pay", 900.0, 3_000L));

        DataStream<Rule> rules = env.fromData(
                new Rule("pay", 300.0),
                new Rule("withdraw", 5000.0));

        applyRules(events, rules).print("rule-alert");

        env.execute("BroadcastStateJob");
    }

    /**
     * 事件流按 user 分区，规则流广播到所有并行实例；每个实例都持有完整规则副本。
     */
    public static DataStream<String> applyRules(DataStream<UserEvent> events, DataStream<Rule> rules) {
        MapStateDescriptor<String, Double> ruleDescriptor =
                new MapStateDescriptor<>("rules", String.class, Double.class);

        BroadcastStream<Rule> broadcastRules = rules.broadcast(ruleDescriptor);

        return events
                .keyBy(event -> event.user)
                .connect(broadcastRules)
                .process(new KeyedBroadcastProcessFunction<String, UserEvent, Rule, String>() {

                    @Override
                    public void processElement(UserEvent value, ReadOnlyContext ctx,
                                               Collector<String> out) throws Exception {
                        ReadOnlyBroadcastState<String, Double> state =
                                ctx.getBroadcastState(ruleDescriptor);
                        Double threshold = state.get(value.action);
                        if (threshold != null && value.amount > threshold) {
                            out.collect(String.format("告警: 用户 %s 的 %s 金额 %.2f 超过阈值 %.2f",
                                    value.user, value.action, value.amount, threshold));
                        }
                    }

                    @Override
                    public void processBroadcastElement(Rule value, Context ctx,
                                                        Collector<String> out) throws Exception {
                        BroadcastState<String, Double> state = ctx.getBroadcastState(ruleDescriptor);
                        state.put(value.action, value.threshold);
                    }
                });
    }
}
