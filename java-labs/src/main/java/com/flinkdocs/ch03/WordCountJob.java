package com.flinkdocs.ch03;

import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.Collector;

/**
 * 第 03 章 · 第一个 DataStream 作业：实时词频统计（WordCount）。
 *
 * <p>运行方式（本地 MiniCluster，无需 Docker）：
 * <pre>
 * mvn -q compile exec:exec -Dexec.mainClass=com.flinkdocs.ch03.WordCountJob
 * </pre>
 *
 * <p>提交到 Docker 集群：
 * <pre>
 * docker compose exec jobmanager ./bin/flink run -c com.flinkdocs.ch03.WordCountJob /opt/flink/java-labs/target/flink-labs-1.0.0.jar
 * </pre>
 */
public class WordCountJob {

    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        // 本地演示固定并行度为 1，便于观察输出顺序；提交到集群时可去掉
        env.setParallelism(1);

        // Flink 2.x：使用 fromData 构造有界数据源
        DataStream<String> lines = env.fromData(
                "hello flink",
                "hello world",
                "flink streaming",
                "hello flink");

        DataStream<Tuple2<String, Integer>> counts = wordCount(lines);
        counts.print("wordcount");

        env.execute("WordCountJob");
    }

    /**
     * 核心计算逻辑：拆词 → 映射为 (word, 1) → 按 word 分组 → 求和。
     * 抽成静态方法便于单元测试复用。
     */
    public static DataStream<Tuple2<String, Integer>> wordCount(DataStream<String> lines) {
        return lines
                .flatMap((String line, Collector<String> out) -> {
                    for (String word : line.toLowerCase().split("\\s+")) {
                        if (!word.isEmpty()) {
                            out.collect(word);
                        }
                    }
                })
                // 使用 lambda 时需显式声明返回类型，避免类型擦除
                .returns(Types.STRING)
                .map(word -> Tuple2.of(word, 1))
                .returns(Types.TUPLE(Types.STRING, Types.INT))
                .keyBy(value -> value.f0)
                .sum(1);
    }
}
