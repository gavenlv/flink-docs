package com.flinkdocs.ch07;

import com.flinkdocs.common.UserEvent;
import com.flinkdocs.testutil.CollectingSink;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class KeyedStateJobTest {

    private static final String SINK_ID = "keyed-state-test";

    @BeforeEach
    void setUp() {
        CollectingSink.reset(SINK_ID);
    }

    @Test
    void shouldMaintainCountTotalAndRecentActionsPerUser() throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.createLocalEnvironment(1);
        DataStream<UserEvent> events = env.fromData(
                new UserEvent("alice", "view", 0.0, 1_000L),
                new UserEvent("bob", "pay", 88.0, 2_000L),
                new UserEvent("alice", "pay", 100.0, 3_000L),
                new UserEvent("alice", "pay", 200.0, 4_000L));

        KeyedStateJob.summarizeByUser(events).sinkTo(new CollectingSink<>(SINK_ID));
        env.execute("KeyedStateJobTest");

        List<String> results = CollectingSink.results(SINK_ID);
        assertEquals(4, results.size());
        assertTrue(results.stream().anyMatch(r -> r.contains("user=alice count=3 total=300.00") && r.contains("view")));
        assertTrue(results.stream().anyMatch(r -> r.contains("user=bob count=1 total=88.00")));
    }
}
