package com.flinkdocs.ch04;

import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

/**
 * 第 04 章 · Side Output（侧输出流）与 ProcessFunction 演示。
 *
 * <p>运行：mvn -q compile exec:exec -Dexec.mainClass=com.flinkdocs.ch04.SideOutputJob
 */
public class SideOutputJob {

    /** 大额可疑订单侧输出标签（Flink 2.x 使用 TypeInformation 声明类型）。 */
    public static final OutputTag<Order> FRAUD_TAG =
            new OutputTag<>("fraud-order", TypeInformation.of(Order.class));

    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        DataStream<Order> orders = env.fromData(
                new Order(1L, "alice", "phone", 6999.0, 1000L),
                new Order(2L, "bob", "book", 59.0, 2000L),
                new Order(3L, "carol", "laptop", 8999.0, 3000L),
                new Order(4L, "dave", "book", 39.0, 4000L));

        SingleOutputStreamOperator<Order> normal = splitOrders(orders);
        DataStream<Order> fraud = normal.getSideOutput(FRAUD_TAG);

        normal.print("normal");
        fraud.print("fraud");

        env.execute("SideOutputJob");
    }

    /**
     * 将订单拆分为主输出（正常订单）与侧输出（金额 > 5000 的订单）。
     */
    public static SingleOutputStreamOperator<Order> splitOrders(DataStream<Order> orders) {
        return orders.process(new ProcessFunction<Order, Order>() {
            @Override
            public void processElement(Order value, Context ctx, Collector<Order> out) {
                if (value.amount > 5000) {
                    ctx.output(FRAUD_TAG, value);
                } else {
                    out.collect(value);
                }
            }
        });
    }
}
