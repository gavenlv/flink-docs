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

class ProcessFunctionTimerJobTest {

    private static final String SINK_ID = "timer-job-test";

    @BeforeEach
    void setUp() {
        CollectingSink.reset(SINK_ID);
    }

    @Test
    void shouldFireOneTimeoutPerUserAfterLastEvent() throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.createLocalEnvironment(1);
        DataStream<UserEvent> events = env.fromData(
                new UserEvent("alice", "pay", 100.0, 1_000L),
                new UserEvent("alice", "pay", 200.0, 3_000L),
                new UserEvent("bob", "pay", 50.0, 2_000L),
                new UserEvent("alice", "pay", 300.0, 15_000L));

        ProcessFunctionTimerJob.idleUsers(events).sinkTo(new CollectingSink<>(SINK_ID));
        env.execute("ProcessFunctionTimerJobTest");

        List<String> results = CollectingSink.results(SINK_ID);
        // 每个用户最终只有一个生效的定时器：alice -> 15000+5000=20000，bob -> 2000+5000=7000
        assertEquals(2, results.size());
        assertTrue(results.stream().anyMatch(r -> r.contains("alice") && r.contains("20000")));
        assertTrue(results.stream().anyMatch(r -> r.contains("bob") && r.contains("7000")));
    }
}
