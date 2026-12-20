package com.flinkdocs.ch07;

import com.flinkdocs.common.UserEvent;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

import java.time.Duration;

/**
 * 第 07 章 · State TTL 示例：10 秒内相同 (user, action) 只接受一次（幂等去重）。
 *
 * <p>运行：mvn -q compile exec:exec -Dexec.mainClass=com.flinkdocs.ch07.StateTtlJob
 */
public class StateTtlJob {

    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        DataStream<UserEvent> events = env.fromData(
                new UserEvent("alice", "pay", 100.0, 1_000L),
                new UserEvent("alice", "pay", 100.0, 2_000L),
                new UserEvent("bob", "pay", 50.0, 3_000L),
                new UserEvent("alice", "view", 0.0, 4_000L));

        dedupWithTtl(events).print("ttl-dedup");

        env.execute("StateTtlJob");
    }

    /** 基于 State TTL 的简易去重：状态 10 秒未更新即过期。 */
    public static DataStream<String> dedupWithTtl(DataStream<UserEvent> events) {
        return events
                .keyBy(event -> event.user + ":" + event.action)
                .process(new KeyedProcessFunction<String, UserEvent, String>() {

                    private transient ValueState<Boolean> seen;

                    @Override
                    public void open(OpenContext openContext) {
                        StateTtlConfig ttlConfig = StateTtlConfig
                                .newBuilder(Duration.ofSeconds(10))
                                // 仅在创建与写入时更新过期时间
                                .setUpdateType(StateTtlConfig.UpdateType.OnCreateAndWrite)
                                // 过期但尚未清理的状态也绝不返回给用户
                                .setStateVisibility(StateTtlConfig.StateVisibility.NeverReturnExpired)
                                .build();

                        ValueStateDescriptor<Boolean> descriptor =
                                new ValueStateDescriptor<>("seen", Boolean.class);
                        descriptor.enableTimeToLive(ttlConfig);
                        seen = getRuntimeContext().getState(descriptor);
                    }

                    @Override
                    public void processElement(UserEvent value, Context ctx, Collector<String> out)
                            throws Exception {
                        if (seen.value() == null) {
                            seen.update(true);
                            out.collect("接受: " + value.user + " -> " + value.action
                                    + " @ " + value.timestamp);
                        }
                    }
                });
    }
}
