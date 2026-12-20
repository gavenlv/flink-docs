package com.flinkdocs.ch12;

import com.flinkdocs.common.UserEvent;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;

import java.time.Duration;
import java.util.concurrent.ThreadLocalRandom;

/**
 * 第 12 章 · 数据倾斜治理：两阶段聚合（加盐局部聚合 → 去盐全局聚合）。
 *
 * <p>场景：某个“大客户”订单量远超其他用户，直接 keyBy(user) 会导致单个 Subtask 成为热点。
 * 解决思路：给 key 加随机盐拆分为多个局部 key 先聚合，再去掉盐做二次聚合。
 *
 * <p>注意：第一阶段必须对每个局部 key 产出“完整的局部结果”后再进入第二阶段，
 * 因此这里用事件时间窗口聚合（窗口触发时每个局部 key 只输出一条结果）。
 * 如果直接使用 keyBy + reduce 做第一阶段，其增量更新会被第二阶段重复累加。
 *
 * <p>运行：mvn -q compile exec:exec -Dexec.mainClass=com.flinkdocs.ch12.SkewedAggregationJob
 */
public class SkewedAggregationJob {

    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(2);

        DataStream<UserEvent> events = env.fromData(
                new UserEvent("big-customer", "pay", 100.0, 1_000L),
                new UserEvent("big-customer", "pay", 200.0, 2_000L),
                new UserEvent("big-customer", "pay", 300.0, 3_000L),
                new UserEvent("big-customer", "pay", 400.0, 4_000L),
                new UserEvent("small-customer", "pay", 50.0, 5_000L));

        aggregateWithSalting(events, 4).print("salted-result");

        env.execute("SkewedAggregationJob");
    }

    /**
     * 两阶段聚合：
     * 1) 第一阶段：key = user#salt，在 10 秒事件时间窗口内局部求和，每个局部 key 只输出一条；
     * 2) 第二阶段：去掉盐后 key = user，再次 reduce 得到全局结果（增量更新，最后一条即最终值）。
     */
    public static DataStream<Tuple2<String, Double>> aggregateWithSalting(
            DataStream<UserEvent> events, int saltCount) {
        WatermarkStrategy<UserEvent> strategy = WatermarkStrategy
                .<UserEvent>forMonotonousTimestamps()
                .withTimestampAssigner((event, recordTimestamp) -> event.timestamp);

        DataStream<Tuple2<String, Double>> partialSums = events
                .assignTimestampsAndWatermarks(strategy)
                .map(event -> Tuple2.of(
                        event.user + "#" + ThreadLocalRandom.current().nextInt(saltCount),
                        event.amount))
                .returns(Types.TUPLE(Types.STRING, Types.DOUBLE))
                .keyBy(tuple -> tuple.f0)
                .window(TumblingEventTimeWindows.of(Duration.ofSeconds(10)))
                .reduce((a, b) -> Tuple2.of(a.f0, a.f1 + b.f1));

        return partialSums
                .map(tuple -> Tuple2.of(
                        tuple.f0.substring(0, tuple.f0.lastIndexOf('#')),
                        tuple.f1))
                .returns(Types.TUPLE(Types.STRING, Types.DOUBLE))
                .keyBy(tuple -> tuple.f0)
                .reduce((a, b) -> Tuple2.of(a.f0, a.f1 + b.f1));
    }
}
