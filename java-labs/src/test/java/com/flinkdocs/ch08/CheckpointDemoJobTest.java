package com.flinkdocs.ch08;

import com.flinkdocs.common.UserEvent;
import com.flinkdocs.testutil.CollectingSink;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.ExternalizedCheckpointRetention;
import org.apache.flink.configuration.RestartStrategyOptions;
import org.apache.flink.configuration.StateBackendOptions;
import org.apache.flink.core.execution.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CheckpointDemoJobTest {

    private static final String SINK_ID = "checkpoint-demo-test";

    @BeforeEach
    void setUp() {
        CollectingSink.reset(SINK_ID);
    }

    @Test
    void buildConfigShouldSetCheckpointAndRestartOptions() {
        Configuration config = CheckpointDemoJob.buildConfig("file:///opt/flink/checkpoints");

        assertEquals(Duration.ofSeconds(5), config.get(CheckpointingOptions.CHECKPOINTING_INTERVAL));
        assertEquals(CheckpointingMode.EXACTLY_ONCE,
                config.get(CheckpointingOptions.CHECKPOINTING_CONSISTENCY_MODE));
        assertEquals("filesystem", config.get(CheckpointingOptions.CHECKPOINT_STORAGE));
        assertEquals("file:///opt/flink/checkpoints",
                config.get(CheckpointingOptions.CHECKPOINTS_DIRECTORY));
        assertEquals(ExternalizedCheckpointRetention.RETAIN_ON_CANCELLATION,
                config.get(CheckpointingOptions.EXTERNALIZED_CHECKPOINT_RETENTION));
        assertEquals("hashmap", config.get(StateBackendOptions.STATE_BACKEND));
        assertEquals("fixed-delay", config.get(RestartStrategyOptions.RESTART_STRATEGY));
        assertEquals(3, config.get(RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_ATTEMPTS));
        assertEquals(Duration.ofSeconds(5),
                config.get(RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_DELAY));
    }

    @Test
    void parseEventsShouldDropInvalidLines() throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.createLocalEnvironment(1);
        DataStream<String> lines = env.fromData("alice,100.5", "invalid-line", "bob,not-a-number", "bob,50");

        CheckpointDemoJob.parseEvents(lines).sinkTo(new CollectingSink<>(SINK_ID));
        env.execute("parseEventsTest");

        List<UserEvent> results = CollectingSink.results(SINK_ID);
        assertEquals(2, results.size());
        assertTrue(results.stream().anyMatch(e -> e.user.equals("alice") && e.amount == 100.5));
        assertTrue(results.stream().anyMatch(e -> e.user.equals("bob") && e.amount == 50.0));
    }
}
