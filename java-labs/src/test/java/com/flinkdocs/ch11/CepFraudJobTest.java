package com.flinkdocs.ch11;

import com.flinkdocs.testutil.CollectingSink;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CepFraudJobTest {

    private static final String SINK_ID = "cep-fraud-test";

    @BeforeEach
    void setUp() {
        CollectingSink.reset(SINK_ID);
    }

    @Test
    void shouldDetectThreeLargeTransactionsWithinOneMinute() throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.createLocalEnvironment(1);
        DataStream<Transaction> transactions = env.fromData(
                new Transaction("tx-1", "alice", 1500.0, 1_000L),
                new Transaction("tx-2", "alice", 200.0, 2_000L),
                new Transaction("tx-3", "alice", 2200.0, 3_000L),
                new Transaction("tx-4", "alice", 3000.0, 4_000L),
                new Transaction("tx-5", "bob", 500.0, 5_000L),
                new Transaction("tx-6", "bob", 600.0, 6_000L),
                new Transaction("tx-7", "bob", 700.0, 7_000L));

        CepFraudJob.detectFraud(transactions).sinkTo(new CollectingSink<>(SINK_ID));
        env.execute("CepFraudJobTest");

        List<String> alerts = CollectingSink.results(SINK_ID);
        assertEquals(1, alerts.size());
        assertTrue(alerts.get(0).contains("alice"));
        assertTrue(alerts.get(0).contains("6700.00"));
    }
}
