package com.flinkdocs.ch10;

import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.WriterInitContext;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

/**
 * 第 10 章 · 自定义 Sink V2 示例：实现 Sink 与 SinkWriter 接口。
 *
 * <p>Flink 2.x 已移除 SinkFunction / Sink V1，自定义输出请实现
 * {@link Sink}（通常配合 {@link SinkWriter}）。
 *
 * <p>运行：mvn -q compile exec:exec -Dexec.mainClass=com.flinkdocs.ch10.CustomSinkJob
 */
public class CustomSinkJob {

    /** 简单的日志输出 Sink，同时上报自定义计数器指标。 */
    public static class LoggingSink implements Sink<String> {

        @Override
        public SinkWriter<String> createWriter(WriterInitContext context) {
            return new SinkWriter<String>() {
                private final Counter recordsOut =
                        context.metricGroup().getNumRecordsSendCounter();

                @Override
                public void write(String element, Context sinkWriterContext) {
                    recordsOut.inc();
                    System.out.println("[LoggingSink] " + element);
                }

                @Override
                public void flush(boolean endOfInput) {
                    // 无需缓冲，直接输出
                }

                @Override
                public void close() {
                    // 释放资源
                }
            };
        }
    }

    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        env.fromData("order-1", "order-2", "order-3")
                .map(String::toUpperCase)
                .sinkTo(new LoggingSink());

        env.execute("CustomSinkJob");
    }
}
