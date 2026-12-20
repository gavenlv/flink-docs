package com.flinkdocs.ch10;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.core.execution.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

/**
 * 第 10 章 · Kafka Source → 转换 → Kafka Sink（端到端 Exactly-Once）。
 *
 * <p>运行前先创建主题：
 * <pre>
 * docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:29092 \
 *   --create --topic orders-input --partitions 3 --replication-factor 1
 * docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:29092 \
 *   --create --topic orders-output --partitions 3 --replication-factor 1
 * </pre>
 *
 * <p>Docker 集群运行：
 * <pre>
 * docker compose exec jobmanager ./bin/flink run -c com.flinkdocs.ch10.KafkaPipelineJob \
 *   /opt/flink/java-labs/target/flink-labs-1.0.0.jar kafka:29092 orders-input orders-output
 * </pre>
 */
public class KafkaPipelineJob {

    public static void main(String[] args) throws Exception {
        String bootstrapServers = args.length > 0 ? args[0] : "localhost:9092";
        String inputTopic = args.length > 1 ? args[1] : "orders-input";
        String outputTopic = args.length > 2 ? args[2] : "orders-output";

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        // Kafka Sink 的 EXACTLY_ONCE 依赖 Checkpoint 完成两阶段提交
        env.enableCheckpointing(5_000, CheckpointingMode.EXACTLY_ONCE);

        KafkaSource<String> source = KafkaSource.<String>builder()
                .setBootstrapServers(bootstrapServers)
                .setTopics(inputTopic)
                .setGroupId("flink-labs-kafka-pipeline")
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();

        DataStream<String> input = env.fromSource(
                source, WatermarkStrategy.noWatermarks(), "kafka-source");

        KafkaSink<String> sink = KafkaSink.<String>builder()
                .setBootstrapServers(bootstrapServers)
                .setRecordSerializer(KafkaRecordSerializationSchema.builder()
                        .setTopic(outputTopic)
                        .setValueSerializationSchema(new SimpleStringSchema())
                        .build())
                .setDeliveryGuarantee(DeliveryGuarantee.EXACTLY_ONCE)
                .setTransactionalIdPrefix("flink-labs-kafka-pipeline-")
                // Kafka Broker 默认 transaction.max.timeout.ms=900000，需与 Sink 事务超时对齐
                .setProperty("transaction.timeout.ms", "900000")
                .build();

        input.map(String::toUpperCase).sinkTo(sink);

        env.execute("KafkaPipelineJob");
    }
}
