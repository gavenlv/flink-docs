package com.flinkdocs.ch04;

import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.Collector;

/**
 * 第 04 章 · DataStream API 常用算子演示：filter / map / flatMap / keyBy / reduce。
 *
 * <p>运行：mvn -q compile exec:exec -Dexec.mainClass=com.flinkdocs.ch04.DataStreamApiDemoJob
 */
public class DataStreamApiDemoJob {

    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        DataStream<Order> orders = env.fromData(
                new Order(1L, "alice", "phone", 6999.0, 1000L),
                new Order(2L, "bob", "book", 59.0, 2000L),
                new Order(3L, "alice", "book", 39.0, 3000L),
                new Order(4L, "carol", "laptop", 8999.0, 4000L),
                new Order(5L, "bob", "phone", 5999.0, 5000L));

        highValueOrders(orders).print("high-value");
        userAndCategoryTags(orders).print("tags");
        maxOrderPerUser(orders).print("max-order");

        env.execute("DataStreamApiDemoJob");
    }

    /** filter + map：筛选大额订单并格式化。 */
    public static DataStream<String> highValueOrders(DataStream<Order> orders) {
        return orders
                .filter(order -> order.amount >= 1000)
                .map(order -> order.user + " 消费 " + order.amount + " 元");
    }

    /** flatMap：一条记录可以产生零条或多条输出。 */
    public static DataStream<String> userAndCategoryTags(DataStream<Order> orders) {
        return orders
                .flatMap((Order order, Collector<String> out) -> {
                    out.collect("user:" + order.user);
                    out.collect("category:" + order.category);
                })
                .returns(Types.STRING);
    }

    /** keyBy + reduce：按用户分组，保留每个用户金额最大的一笔订单。 */
    public static DataStream<Order> maxOrderPerUser(DataStream<Order> orders) {
        return orders
                .keyBy(order -> order.user)
                .reduce((a, b) -> a.amount >= b.amount ? a : b);
    }
}
