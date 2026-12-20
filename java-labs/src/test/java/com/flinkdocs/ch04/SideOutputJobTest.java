package com.flinkdocs.ch04;

import com.flinkdocs.testutil.CollectingSink;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SideOutputJobTest {

    private static final String MAIN_SINK = "side-output-main";
    private static final String FRAUD_SINK = "side-output-fraud";

    @BeforeEach
    void setUp() {
        CollectingSink.reset(MAIN_SINK);
        CollectingSink.reset(FRAUD_SINK);
    }

    @Test
    void shouldSplitOrdersIntoMainAndSideOutput() throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.createLocalEnvironment(1);
        DataStream<Order> orders = env.fromData(
                new Order(1L, "alice", "phone", 6999.0, 1000L),
                new Order(2L, "bob", "book", 59.0, 2000L),
                new Order(3L, "carol", "laptop", 8999.0, 3000L),
                new Order(4L, "dave", "book", 39.0, 4000L));

        SingleOutputStreamOperator<Order> normal = SideOutputJob.splitOrders(orders);
        normal.sinkTo(new CollectingSink<>(MAIN_SINK));
        normal.getSideOutput(SideOutputJob.FRAUD_TAG).sinkTo(new CollectingSink<>(FRAUD_SINK));

        env.execute("SideOutputJobTest");

        List<Order> normalResults = CollectingSink.results(MAIN_SINK);
        List<Order> fraudResults = CollectingSink.results(FRAUD_SINK);
        assertEquals(2, normalResults.size());
        assertEquals(2, fraudResults.size());
        assertTrue(fraudResults.stream().allMatch(o -> o.amount > 5000));
    }
}
