package com.flinkdocs.ch09;

import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.types.Row;

/**
 * 第 09 章 · Table API 进阶：fromValues 构造维表与事实表，执行 SQL Join 聚合。
 *
 * <p>运行：mvn -q compile exec:exec -Dexec.mainClass=com.flinkdocs.ch09.TableApiJoinJob
 */
public class TableApiJoinJob {

    public static void main(String[] args) {
        TableEnvironment tEnv = TableEnvironment.create(EnvironmentSettings.inBatchMode());

        Table users = tEnv.fromValues(
                DataTypes.ROW(
                        DataTypes.FIELD("user_id", DataTypes.BIGINT()),
                        DataTypes.FIELD("name", DataTypes.STRING()),
                        DataTypes.FIELD("city", DataTypes.STRING())),
                Row.of(1L, "Alice", "Shanghai"),
                Row.of(2L, "Bob", "Beijing"),
                Row.of(3L, "Carol", "Shenzhen"));
        tEnv.createTemporaryView("users", users);

        Table orders = tEnv.fromValues(
                DataTypes.ROW(
                        DataTypes.FIELD("order_id", DataTypes.BIGINT()),
                        DataTypes.FIELD("user_id", DataTypes.BIGINT()),
                        DataTypes.FIELD("amount", DataTypes.DOUBLE())),
                Row.of(1001L, 1L, 6999.0),
                Row.of(1002L, 1L, 39.0),
                Row.of(1003L, 2L, 59.0),
                Row.of(1004L, 4L, 120.0));
        tEnv.createTemporaryView("orders", orders);

        // 内连接：user_id=4 的订单因维表无对应用户而被过滤
        tEnv.executeSql("SELECT u.name, u.city, COUNT(*) AS order_cnt, SUM(o.amount) AS total_amount\n"
                + "FROM orders o\n"
                + "JOIN users u ON o.user_id = u.user_id\n"
                + "GROUP BY u.name, u.city\n"
                + "ORDER BY total_amount DESC").print();

        // 左连接：保留所有订单，维表缺失时补 NULL
        tEnv.executeSql("SELECT o.order_id, u.name, o.amount\n"
                + "FROM orders o\n"
                + "LEFT JOIN users u ON o.user_id = u.user_id\n"
                + "ORDER BY o.order_id").print();
    }
}
