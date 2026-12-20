package com.flinkdocs.ch06;

import com.flinkdocs.common.UserEvent;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

import java.time.Duration;

/**
 * 第 06 章 · 事件时间滚动窗口 + Watermark 示例。
 *
 * <p>运行：mvn -q compile exec:exec -Dexec.mainClass=com.flinkdocs.ch06.EventTimeWindowJob
 */
public class EventTimeWindowJob {

    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        // 故意让事件乱序到达：alice 的 ts=4000 在 ts=11000 之后才到（仍在 2 秒乱序容忍范围内）
        DataStream<UserEvent> events = env.fromData(
                new UserEvent("alice", "pay", 100.0, 1_000L),
                new UserEvent("alice", "pay", 200.0, 4_000L),
                new UserEvent("bob", "pay", 50.0, 2_000L),
                new UserEvent("alice", "pay", 300.0, 11_000L),
                new UserEvent("bob", "pay", 150.0, 12_000L),
                new UserEvent("alice", "pay", 400.0, 21_000L));

        windowedRevenue(events).print("window-revenue");

        env.execute("EventTimeWindowJob");
    }

    /**
     * 每 10 秒一个事件时间滚动窗口，按用户统计订单数与总金额。
     */
    public static DataStream<String> windowedRevenue(DataStream<UserEvent> events) {
        WatermarkStrategy<UserEvent> strategy = WatermarkStrategy
                .<UserEvent>forBoundedOutOfOrderness(Duration.ofSeconds(2))
                .withTimestampAssigner((event, recordTimestamp) -> event.timestamp)
                // 某个分区长时间无数据时标记为空闲，避免拖住整个 Watermark
                .withIdleness(Duration.ofSeconds(10));

        return events
                .assignTimestampsAndWatermarks(strategy)
                .keyBy(event -> event.user)
                .window(TumblingEventTimeWindows.of(Duration.ofSeconds(10)))
                // 增量聚合：状态只保存累加器，窗口触发时再输出
                .aggregate(new RevenueAggregate(), new WindowResultFunction());
    }

    /** 增量聚合累加器：需为 public 静态类、有无参构造与 public 字段，便于 Flink 序列化。 */
    public static class RevenueAcc {
        public double total;
        public long count;

        public RevenueAcc() {
        }
    }

    /** AggregateFunction：逐条累加，不缓存窗口内全部元素。 */
    public static class RevenueAggregate
            implements AggregateFunction<UserEvent, RevenueAcc, RevenueAcc> {

        @Override
        public RevenueAcc createAccumulator() {
            return new RevenueAcc();
        }

        @Override
        public RevenueAcc add(UserEvent value, RevenueAcc acc) {
            acc.total += value.amount;
            acc.count++;
            return acc;
        }

        @Override
        public RevenueAcc getResult(RevenueAcc acc) {
            return acc;
        }

        @Override
        public RevenueAcc merge(RevenueAcc a, RevenueAcc b) {
            a.total += b.total;
            a.count += b.count;
            return a;
        }
    }

    /** 窗口触发时补充窗口元数据（起止时间）。 */
    public static class WindowResultFunction
            extends ProcessWindowFunction<RevenueAcc, String, String, TimeWindow> {

        @Override
        public void process(String key, Context ctx, Iterable<RevenueAcc> elements,
                            Collector<String> out) {
            RevenueAcc acc = elements.iterator().next();
            TimeWindow window = ctx.window();
            out.collect(String.format("%s 窗口[%d, %d) 订单数=%d 总金额=%.2f",
                    key, window.getStart(), window.getEnd(), acc.count, acc.total));
        }
    }
}
