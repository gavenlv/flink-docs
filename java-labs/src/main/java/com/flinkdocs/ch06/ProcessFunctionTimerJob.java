package com.flinkdocs.ch06;

import com.flinkdocs.common.UserEvent;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

/**
 * 第 06 章 · KeyedProcessFunction + 事件时间定时器：检测用户“沉默超时”。
 *
 * <p>每个用户维护一个最新定时器：新事件到来时取消旧定时器并注册新定时器；
 * 当 Watermark 越过定时器时间仍未收到新事件，则触发 onTimer 输出超时提醒。
 *
 * <p>运行：mvn -q compile exec:exec -Dexec.mainClass=com.flinkdocs.ch06.ProcessFunctionTimerJob
 */
public class ProcessFunctionTimerJob {

    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        DataStream<UserEvent> events = env.fromData(
                new UserEvent("alice", "pay", 100.0, 1_000L),
                new UserEvent("alice", "pay", 200.0, 3_000L),
                new UserEvent("bob", "pay", 50.0, 2_000L),
                new UserEvent("alice", "pay", 300.0, 15_000L));

        idleUsers(events).print("idle-users");

        env.execute("ProcessFunctionTimerJob");
    }

    /** 用户超过 5 秒无新事件则输出一条超时记录。 */
    public static DataStream<String> idleUsers(DataStream<UserEvent> events) {
        WatermarkStrategy<UserEvent> strategy = WatermarkStrategy
                .<UserEvent>forMonotonousTimestamps()
                .withTimestampAssigner((event, recordTimestamp) -> event.timestamp);

        return events
                .assignTimestampsAndWatermarks(strategy)
                .keyBy(event -> event.user)
                .process(new KeyedProcessFunction<String, UserEvent, String>() {

                    private transient ValueState<Long> timerState;

                    @Override
                    public void open(OpenContext openContext) {
                        timerState = getRuntimeContext().getState(
                                new ValueStateDescriptor<>("timer-ts", Long.class));
                    }

                    @Override
                    public void processElement(UserEvent value, Context ctx, Collector<String> out)
                            throws Exception {
                        Long oldTimer = timerState.value();
                        if (oldTimer != null) {
                            ctx.timerService().deleteEventTimeTimer(oldTimer);
                        }
                        long newTimer = value.timestamp + 5_000;
                        ctx.timerService().registerEventTimeTimer(newTimer);
                        timerState.update(newTimer);
                    }

                    @Override
                    public void onTimer(long timestamp, OnTimerContext ctx, Collector<String> out)
                            throws Exception {
                        timerState.clear();
                        out.collect(ctx.getCurrentKey() + " 超过 5 秒无新事件，定时器触发时间=" + timestamp);
                    }
                });
    }
}
