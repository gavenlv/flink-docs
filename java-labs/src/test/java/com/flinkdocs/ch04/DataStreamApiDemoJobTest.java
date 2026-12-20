package com.flinkdocs.ch04;

import com.flinkdocs.testutil.CollectingSink;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DataStreamApiDemoJobTest {

    private static final String SINK_ID = "datastream-demo-test";

    @BeforeEach
    void setUp() {
        CollectingSink.reset(SINK_ID);
    }

    private DataStream<Order> sampleOrders(StreamExecutionEnvironment env) {
        return env.fromData(
                new Order(1L, "alice", "phone", 6999.0, 1000L),
                new Order(2L, "bob", "book", 59.0, 2000L),
                new Order(3L, "alice", "book", 39.0, 3000L),
                new Order(4L, "carol", "laptop", 8999.0, 4000L),
                new Order(5L, "bob", "phone", 5999.0, 5000L));
    }

    @Test
    void highValueOrdersShouldFilterAndFormat() throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.createLocalEnvironment(1);
        DataStreamApiDemoJob.highValueOrders(sampleOrders(env))
                .sinkTo(new CollectingSink<>(SINK_ID));
        env.execute("highValueOrdersTest");

        List<String> results = CollectingSink.results(SINK_ID);
        assertEquals(3, results.size());
        assertTrue(results.contains("alice 消费 6999.0 元"));
        assertTrue(results.contains("carol 消费 8999.0 元"));
        assertTrue(results.contains("bob 消费 5999.0 元"));
    }

    @Test
    void maxOrderPerUserShouldKeepLargestOrder() throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.createLocalEnvironment(1);
        DataStreamApiDemoJob.maxOrderPerUser(sampleOrders(env))
                .sinkTo(new CollectingSink<>(SINK_ID));
        env.execute("maxOrderPerUserTest");

        List<Order> results = CollectingSink.results(SINK_ID);
        // keyBy + reduce 是增量输出：每条输入都会产生一条更新，共 5 条
        assertEquals(5, results.size());
        // 同一 key 内顺序保持，取每个用户最后一条更新即为最大金额订单
        assertTrue(results.stream().filter(o -> o.user.equals("alice")).reduce((a, b) -> b)
                .map(o -> o.amount == 6999.0).orElse(false));
        assertTrue(results.stream().filter(o -> o.user.equals("bob")).reduce((a, b) -> b)
                .map(o -> o.amount == 5999.0).orElse(false));
        assertTrue(results.stream().filter(o -> o.user.equals("carol")).reduce((a, b) -> b)
                .map(o -> o.amount == 8999.0).orElse(false));
    }
}
