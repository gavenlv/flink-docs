package com.flinkdocs.ch10;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.connector.source.lib.NumberSequenceSource;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

/**
 * 第 10 章 · 新 Source API（FLIP-27）示例：使用内置的 NumberSequenceSource。
 *
 * <p>Flink 2.x 移除了 SourceFunction，统一使用 Source + WatermarkStrategy 的
 * {@code env.fromSource(...)} 方式。
 *
 * <p>运行：mvn -q compile exec:exec -Dexec.mainClass=com.flinkdocs.ch10.NumberSequenceSourceJob
 */
public class NumberSequenceSourceJob {

    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(2);

        env.fromSource(new NumberSequenceSource(1L, 20L),
                        WatermarkStrategy.noWatermarks(), "number-sequence")
                .map(n -> n + " 的平方是 " + (n * n))
                .print("square");

        env.execute("NumberSequenceSourceJob");
    }
}
