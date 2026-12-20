package com.flinkdocs.ch04;

import org.apache.flink.api.common.serialization.SimpleStringEncoder;
import org.apache.flink.connector.file.sink.FileSink;
import org.apache.flink.core.fs.Path;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.filesystem.OutputFileConfig;
import org.apache.flink.streaming.api.functions.sink.filesystem.bucketassigners.DateTimeBucketAssigner;

import java.time.Duration;

/**
 * 第 04 章 · Sink V2 示例：使用 FileSink 将结果写入文件系统。
 *
 * <p>本地运行：结果写入 /tmp/flink-labs/file-sink（Windows 建议在 WSL 或 Docker 中运行）
 * <pre>
 * mvn -q compile exec:exec -Dexec.mainClass=com.flinkdocs.ch04.FileSinkJob
 * </pre>
 *
 * <p>Docker 集群运行：结果写入容器内 /opt/flink/data/file-sink，对应宿主机 docker/data/file-sink
 * <pre>
 * docker compose exec jobmanager ./bin/flink run -c com.flinkdocs.ch04.FileSinkJob /opt/flink/java-labs/target/flink-labs-1.0.0.jar
 * </pre>
 */
public class FileSinkJob {

    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        env.enableCheckpointing(5_000);

        String outputDir = args.length > 0 ? args[0] : "file:///opt/flink/data/file-sink";

        DataStream<String> lines = env.fromData(
                "order,1001,alice,6999.00",
                "order,1002,bob,59.00",
                "order,1003,alice,39.00");

        FileSink<String> sink = FileSink
                .forRowFormat(new Path(outputDir), new SimpleStringEncoder<String>("UTF-8"))
                .withBucketAssigner(new DateTimeBucketAssigner<>("yyyy-MM-dd--HH"))
                .withOutputFileConfig(OutputFileConfig.builder()
                        .withPartPrefix("orders")
                        .withPartSuffix(".csv")
                        .build())
                .withRollingPolicy(
                        org.apache.flink.streaming.api.functions.sink.filesystem.rollingpolicies
                                .DefaultRollingPolicy.builder()
                                .withRolloverInterval(Duration.ofSeconds(10))
                                .withInactivityInterval(Duration.ofSeconds(10))
                                .withMaxPartSize(1024 * 1024)
                                .build())
                .build();

        lines.sinkTo(sink);

        env.execute("FileSinkJob");
    }
}
