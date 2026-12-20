package com.flinkdocs.ch13;

import com.flinkdocs.common.UserEvent;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.core.execution.CheckpointingMode;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.Gauge;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

import java.time.Duration;

/**
 * 第 13 章 · 自定义 Metrics 示例：Counter + Gauge 上报到 Prometheus。
 *
 * <p>配合监控栈运行：
 * <pre>
 * cd docker && docker compose --profile monitoring up -d
 * docker compose exec jobmanager ./bin/flink run -c com.flinkdocs.ch13.MetricsJob \
 *   /opt/flink/java-labs/target/flink-labs-1.0.0.jar kafka:29092
 * </pre>
 *
 * <p>在 Prometheus 中可查询（实测指标名）：
 * {@code flink_taskmanager_job_task_operator_processed_events} 与
 * {@code flink_taskmanager_job_task_operator_latest_user_total}，或使用
 * {@code {__name__=~".*processed_events.*"}} 搜索。
 */
public class MetricsJob {

    public static void main(String[] args) throws Exception {
        String bootstrapServers = args.length > 0 ? args[0] : "localhost:9092";

        Configuration config = new Configuration();
        config.set(CheckpointingOptions.CHECKPOINTING_INTERVAL, Duration.ofSeconds(5));
        config.set(CheckpointingOptions.CHECKPOINTING_CONSISTENCY_MODE, CheckpointingMode.EXACTLY_ONCE);
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment(config);
        env.setParallelism(1);

        KafkaSource<String> source = KafkaSource.<String>builder()
                .setBootstrapServers(bootstrapServers)
                .setTopics("user-events")
                .setGroupId("flink-labs-metrics-demo")
                .setStartingOffsets(OffsetsInitializer.latest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();

        DataStream<String> lines = env.fromSource(source, WatermarkStrategy.noWatermarks(), "kafka-user-events");

        lines
                .map(line -> {
                    String[] parts = line.split(",");
                    return new UserEvent(parts[0].trim(), "pay", Double.parseDouble(parts[1].trim()), 0L);
                })
                .keyBy(event -> event.user)
                .process(new MetricsFunction())
                .print("metrics");

        env.execute("MetricsJob");
    }

    /** 在 KeyedProcessFunction 中注册自定义 Counter 与 Gauge。 */
    public static class MetricsFunction extends KeyedProcessFunction<String, UserEvent, String> {

        private transient ValueState<Double> totalState;
        private transient Counter eventCounter;
        private transient volatile double latestTotal;

        @Override
        public void open(OpenContext openContext) {
            totalState = getRuntimeContext().getState(new ValueStateDescriptor<>("total", Double.class));
            eventCounter = getRuntimeContext().getMetricGroup().counter("processed_events");
            getRuntimeContext().getMetricGroup().gauge("latest_user_total",
                    (Gauge<Double>) () -> latestTotal);
        }

        @Override
        public void processElement(UserEvent value, Context ctx, Collector<String> out)
                throws Exception {
            double total = totalState.value() == null ? 0.0 : totalState.value();
            total += value.amount;
            totalState.update(total);
            latestTotal = total;
            eventCounter.inc();
            out.collect(String.format("user=%s total=%.2f", ctx.getCurrentKey(), total));
        }
    }
}
