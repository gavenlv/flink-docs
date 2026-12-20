package com.flinkdocs.ch12;

import com.flinkdocs.common.UserEvent;
import com.flinkdocs.testutil.CollectingSink;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SkewedAggregationJobTest {

    private static final String SINK_ID = "skewed-agg-test";

    @BeforeEach
    void setUp() {
        CollectingSink.reset(SINK_ID);
    }

    @Test
    void saltedAggregationShouldProduceCorrectTotals() throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.createLocalEnvironment(1);
        DataStream<UserEvent> events = env.fromData(
                new UserEvent("big-customer", "pay", 100.0, 1_000L),
                new UserEvent("big-customer", "pay", 200.0, 2_000L),
                new UserEvent("big-customer", "pay", 300.0, 3_000L),
                new UserEvent("big-customer", "pay", 400.0, 4_000L),
                new UserEvent("small-customer", "pay", 50.0, 5_000L));

        SkewedAggregationJob.aggregateWithSalting(events, 4).sinkTo(new CollectingSink<>(SINK_ID));
        env.execute("SkewedAggregationJobTest");

        List<Tuple2<String, Double>> results = CollectingSink.results(SINK_ID);
        // 第二阶段 reduce 是增量输出，输出条数取决于第一阶段产生的局部 key 数量；
        // 同一 key 内顺序保持，取每个用户最后一条即为最终汇总结果
        assertTrue(results.size() >= 2);
        double bigTotal = results.stream().filter(t -> t.f0.equals("big-customer"))
                .reduce((a, b) -> b).map(t -> t.f1).orElse(-1.0);
        double smallTotal = results.stream().filter(t -> t.f0.equals("small-customer"))
                .reduce((a, b) -> b).map(t -> t.f1).orElse(-1.0);
        assertEquals(1000.0, bigTotal);
        assertEquals(50.0, smallTotal);
    }
}
