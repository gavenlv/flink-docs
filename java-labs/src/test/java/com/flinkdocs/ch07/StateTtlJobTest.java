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

class StateTtlJobTest {

    private static final String SINK_ID = "state-ttl-test";

    @BeforeEach
    void setUp() {
        CollectingSink.reset(SINK_ID);
    }

    @Test
    void shouldDedupSameUserAndActionWithinTtl() throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.createLocalEnvironment(1);
        DataStream<UserEvent> events = env.fromData(
                new UserEvent("alice", "pay", 100.0, 1_000L),
                new UserEvent("alice", "pay", 100.0, 2_000L),
                new UserEvent("bob", "pay", 50.0, 3_000L),
                new UserEvent("alice", "view", 0.0, 4_000L));

        StateTtlJob.dedupWithTtl(events).sinkTo(new CollectingSink<>(SINK_ID));
        env.execute("StateTtlJobTest");

        List<String> results = CollectingSink.results(SINK_ID);
        assertEquals(3, results.size());
        assertTrue(results.stream().anyMatch(r -> r.contains("alice -> pay")));
        assertTrue(results.stream().anyMatch(r -> r.contains("bob -> pay")));
        assertTrue(results.stream().anyMatch(r -> r.contains("alice -> view")));
    }
}
