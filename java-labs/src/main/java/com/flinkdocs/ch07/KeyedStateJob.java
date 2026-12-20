package com.flinkdocs.ch07;

import com.flinkdocs.common.UserEvent;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

/**
 * 第 07 章 · Keyed State 示例：ValueState + ListState 实现用户累计统计与最近行为记录。
 *
 * <p>运行：mvn -q compile exec:exec -Dexec.mainClass=com.flinkdocs.ch07.KeyedStateJob
 */
public class KeyedStateJob {

    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        DataStream<UserEvent> events = env.fromData(
                new UserEvent("alice", "view", 0.0, 1_000L),
                new UserEvent("bob", "pay", 88.0, 2_000L),
                new UserEvent("alice", "pay", 100.0, 3_000L),
                new UserEvent("alice", "pay", 200.0, 4_000L));

        summarizeByUser(events).print("keyed-state");

        env.execute("KeyedStateJob");
    }

    /**
     * 按用户维护：事件计数（ValueState）、累计金额（ValueState）、最近 3 次行为（ListState）。
     */
    public static DataStream<String> summarizeByUser(DataStream<UserEvent> events) {
        return events
                .keyBy(event -> event.user)
                .process(new KeyedProcessFunction<String, UserEvent, String>() {

                    private transient ValueState<Long> countState;
                    private transient ValueState<Double> totalState;
                    private transient ListState<String> recentActions;

                    @Override
                    public void open(OpenContext openContext) {
                        countState = getRuntimeContext().getState(
                                new ValueStateDescriptor<>("count", Long.class));
                        totalState = getRuntimeContext().getState(
                                new ValueStateDescriptor<>("total", Double.class));
                        recentActions = getRuntimeContext().getListState(
                                new ListStateDescriptor<>("recent-actions", String.class));
                    }

                    @Override
                    public void processElement(UserEvent value, Context ctx, Collector<String> out)
                            throws Exception {
                        long count = countState.value() == null ? 0L : countState.value();
                        double total = totalState.value() == null ? 0.0 : totalState.value();

                        count++;
                        total += value.amount;
                        countState.update(count);
                        totalState.update(total);

                        recentActions.add(value.action);
                        // 只保留最近 3 条，避免状态无限增长
                        java.util.List<String> kept = new java.util.ArrayList<>();
                        for (String action : recentActions.get()) {
                            kept.add(action);
                        }
                        while (kept.size() > 3) {
                            kept.remove(0);
                        }
                        recentActions.update(kept);

                        out.collect(String.format("user=%s count=%d total=%.2f recent=%s",
                                ctx.getCurrentKey(), count, total, kept));
                    }
                });
    }
}
