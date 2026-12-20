package com.flinkdocs.testutil;

import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.WriterInitContext;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 测试专用 Sink V2：把作业输出收集到静态列表中，便于 JUnit 断言。
 *
 * <p>仅在本地 MiniCluster 测试中使用；通过静态 Map 在算子副本间共享结果。
 */
public class CollectingSink<T> implements Sink<T> {

    private static final Map<String, List<Object>> RESULTS = new ConcurrentHashMap<>();

    private final String id;

    public CollectingSink(String id) {
        this.id = id;
    }

    public static void reset(String id) {
        RESULTS.remove(id);
    }

    @SuppressWarnings("unchecked")
    public static <T> List<T> results(String id) {
        return (List<T>) RESULTS.getOrDefault(id, Collections.emptyList());
    }

    @Override
    public SinkWriter<T> createWriter(WriterInitContext context) {
        List<Object> list = RESULTS.computeIfAbsent(
                id, key -> Collections.synchronizedList(new ArrayList<>()));
        return new SinkWriter<T>() {
            @Override
            public void write(T element, Context sinkWriterContext) {
                list.add(element);
            }

            @Override
            public void flush(boolean endOfInput) {
            }

            @Override
            public void close() {
            }
        };
    }
}
