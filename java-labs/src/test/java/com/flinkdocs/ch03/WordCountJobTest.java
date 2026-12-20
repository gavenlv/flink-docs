package com.flinkdocs.ch03;

import com.flinkdocs.testutil.CollectingSink;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertTrue;

class WordCountJobTest {

    private static final String SINK_ID = "wordcount-test";

    @BeforeEach
    void setUp() {
        CollectingSink.reset(SINK_ID);
    }

    @Test
    void shouldCountWordsCorrectly() throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.createLocalEnvironment(1);
        DataStream<String> lines = env.fromData(
                "hello flink", "hello world", "flink streaming", "hello flink");

        WordCountJob.wordCount(lines).sinkTo(new CollectingSink<>(SINK_ID));
        env.execute("WordCountJobTest");

        List<Tuple2<String, Integer>> results = CollectingSink.results(SINK_ID);
        assertTrue(results.contains(Tuple2.of("hello", 3)));
        assertTrue(results.contains(Tuple2.of("flink", 3)));
        assertTrue(results.contains(Tuple2.of("world", 1)));
        assertTrue(results.contains(Tuple2.of("streaming", 1)));
    }
}
