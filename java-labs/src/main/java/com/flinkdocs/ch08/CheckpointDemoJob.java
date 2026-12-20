package com.flinkdocs.ch08;

import com.flinkdocs.common.UserEvent;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.ExternalizedCheckpointRetention;
import org.apache.flink.configuration.RestartStrategyOptions;
import org.apache.flink.configuration.StateBackendOptions;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.core.execution.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

import java.time.Duration;

/**
 * 第 08 章 · Checkpoint 配置与有状态作业演示（Kafka 源）。
 *
 * <p>作业从 Kafka 主题 {@code user-events} 读取 {@code user,amount} 格式的字符串，
 * 按用户累计订单数与金额，并开启 5 秒 Checkpoint、固定延迟重启策略。
 *
 * <p>本地运行（Kafka 在 localhost:9092）：
 * <pre>
 * mvn -q compile exec:exec -Dexec.mainClass=com.flinkdocs.ch08.CheckpointDemoJob
 * </pre>
 *
 * <p>Docker 集群运行：
 * <pre>
 * docker compose exec jobmanager ./bin/flink run -c com.flinkdocs.ch08.CheckpointDemoJob \
 *   /opt/flink/java-labs/target/flink-labs-1.0.0.jar kafka:29092 file:///opt/flink/checkpoints
 * </pre>
 */
public class CheckpointDemoJob {

    /** 构造 Checkpoint / 状态后端 / 重启策略配置（Flink 2.x 统一通过 Configuration 设置）。 */
    public static Configuration buildConfig(String checkpointDir) {
        Configuration config = new Configuration();
        config.set(CheckpointingOptions.CHECKPOINTING_INTERVAL, Duration.ofSeconds(5));
        config.set(CheckpointingOptions.CHECKPOINTING_CONSISTENCY_MODE, CheckpointingMode.EXACTLY_ONCE);
        config.set(CheckpointingOptions.MIN_PAUSE_BETWEEN_CHECKPOINTS, Duration.ofSeconds(2));
        config.set(CheckpointingOptions.CHECKPOINTING_TIMEOUT, Duration.ofSeconds(60));
        config.set(CheckpointingOptions.MAX_CONCURRENT_CHECKPOINTS, 1);
        config.set(CheckpointingOptions.EXTERNALIZED_CHECKPOINT_RETENTION,
                ExternalizedCheckpointRetention.RETAIN_ON_CANCELLATION);
        config.set(CheckpointingOptions.CHECKPOINT_STORAGE, "filesystem");
        config.set(CheckpointingOptions.CHECKPOINTS_DIRECTORY, checkpointDir);

        // 状态后端：hashmap（堆内存）| rocksdb | forst（存算分离）
        config.set(StateBackendOptions.STATE_BACKEND, "hashmap");

        // 重启策略：固定延迟重启，最多 3 次，每次间隔 5 秒
        config.set(RestartStrategyOptions.RESTART_STRATEGY, "fixed-delay");
        config.set(RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_ATTEMPTS, 3);
        config.set(RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_DELAY, Duration.ofSeconds(5));
        return config;
    }

    public static void main(String[] args) throws Exception {
        String bootstrapServers = args.length > 0 ? args[0] : "localhost:9092";
        String checkpointDir = args.length > 1 ? args[1] : "file:///tmp/flink-labs-checkpoints";

        StreamExecutionEnvironment env =
                StreamExecutionEnvironment.getExecutionEnvironment(buildConfig(checkpointDir));
        env.setParallelism(1);

        KafkaSource<String> source = KafkaSource.<String>builder()
                .setBootstrapServers(bootstrapServers)
                .setTopics("user-events")
                .setGroupId("flink-labs-checkpoint-demo")
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();

        DataStream<String> lines = env.fromSource(source, WatermarkStrategy.noWatermarks(), "kafka-user-events");

        parseEvents(lines)
                .keyBy(event -> event.user)
                .process(new RunningTotalFunction())
                .print("running-total");

        env.execute("CheckpointDemoJob");
    }

    /** 解析 "user,amount" 文本，格式非法的记录直接丢弃。 */
    public static DataStream<UserEvent> parseEvents(DataStream<String> lines) {
        return lines
                .map(line -> {
                    String[] parts = line.split(",");
                    if (parts.length != 2) {
                        return null;
                    }
                    try {
                        return new UserEvent(parts[0].trim(), "pay",
                                Double.parseDouble(parts[1].trim()), System.currentTimeMillis());
                    } catch (NumberFormatException e) {
                        return null;
                    }
                })
                .filter(event -> event != null);
    }

    /** 有状态算子：ValueState 保存每个用户的累计订单数与累计金额。 */
    public static class RunningTotalFunction
            extends KeyedProcessFunction<String, UserEvent, String> {

        private transient ValueState<Long> countState;
        private transient ValueState<Double> totalState;

        @Override
        public void open(OpenContext openContext) {
            countState = getRuntimeContext().getState(new ValueStateDescriptor<>("count", Long.class));
            totalState = getRuntimeContext().getState(new ValueStateDescriptor<>("total", Double.class));
        }

        @Override
        public void processElement(UserEvent value, Context ctx, Collector<String> out)
                throws Exception {
            long count = countState.value() == null ? 0L : countState.value();
            double total = totalState.value() == null ? 0.0 : totalState.value();
            count++;
            total += value.amount;
            countState.update(count);
            totalState.update(total);
            out.collect(String.format("user=%s count=%d total=%.2f", ctx.getCurrentKey(), count, total));
        }
    }
}
