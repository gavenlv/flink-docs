package com.flinkdocs.ch06;

import com.flinkdocs.common.UserEvent;
import com.flinkdocs.testutil.CollectingSink;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class EventTimeWindowJobTest {

    private static final String SINK_ID = "event-time-window-test";

    @BeforeEach
    void setUp() {
        CollectingSink.reset(SINK_ID);
    }

    @Test
    void shouldAggregatePerUserInTumblingEventTimeWindows() throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.createLocalEnvironment(1);
        DataStream<UserEvent> events = env.fromData(
                new UserEvent("alice", "pay", 100.0, 1_000L),
                new UserEvent("alice", "pay", 200.0, 4_000L),
                new UserEvent("bob", "pay", 50.0, 2_000L),
                new UserEvent("alice", "pay", 300.0, 11_000L),
                new UserEvent("bob", "pay", 150.0, 12_000L),
                new UserEvent("alice", "pay", 400.0, 21_000L));

        EventTimeWindowJob.windowedRevenue(events).sinkTo(new CollectingSink<>(SINK_ID));
        env.execute("EventTimeWindowJobTest");

        List<String> results = CollectingSink.results(SINK_ID);
        assertEquals(5, results.size());
        assertTrue(results.stream().anyMatch(r -> r.startsWith("alice 窗口[0, 10000)") && r.contains("订单数=2") && r.contains("总金额=300.00")));
        assertTrue(results.stream().anyMatch(r -> r.startsWith("bob 窗口[0, 10000)") && r.contains("订单数=1") && r.contains("总金额=50.00")));
        assertTrue(results.stream().anyMatch(r -> r.startsWith("alice 窗口[10000, 20000)") && r.contains("订单数=1") && r.contains("总金额=300.00")));
        assertTrue(results.stream().anyMatch(r -> r.startsWith("bob 窗口[10000, 20000)") && r.contains("订单数=1") && r.contains("总金额=150.00")));
        assertTrue(results.stream().anyMatch(r -> r.startsWith("alice 窗口[20000, 30000)") && r.contains("订单数=1") && r.contains("总金额=400.00")));
    }
}
