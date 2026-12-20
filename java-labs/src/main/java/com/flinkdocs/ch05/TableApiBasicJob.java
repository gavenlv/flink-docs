package com.flinkdocs.ch05;

import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.api.TableResult;

/**
 * 第 05 章 · Table API / SQL 入门：用 Java 代码执行 Flink SQL。
 *
 * <p>运行：mvn -q compile exec:exec -Dexec.mainClass=com.flinkdocs.ch05.TableApiBasicJob
 */
public class TableApiBasicJob {

    public static void main(String[] args) {
        // 批模式：datagen 指定 number-of-rows 后生成有限数据，便于本地一次性查看结果
        TableEnvironment tEnv = TableEnvironment.create(EnvironmentSettings.inBatchMode());

        tEnv.executeSql("CREATE TEMPORARY TABLE orders (\n"
                + "    order_id BIGINT,\n"
                + "    user_id  STRING,\n"
                + "    category STRING,\n"
                + "    amount   DECIMAL(10, 2)\n"
                + ") WITH (\n"
                + "    'connector' = 'datagen',\n"
                + "    'number-of-rows' = '10',\n"
                + "    'fields.order_id.kind' = 'sequence',\n"
                + "    'fields.order_id.start' = '1',\n"
                + "    'fields.order_id.end' = '10',\n"
                + "    'fields.user_id.length' = '4',\n"
                + "    'fields.category.length' = '5',\n"
                + "    'fields.amount.min' = '10',\n"
                + "    'fields.amount.max' = '1000'\n"
                + ")");

        TableResult result = tEnv.executeSql(
                "SELECT user_id, COUNT(*) AS order_cnt, SUM(amount) AS total_amount\n"
                        + "FROM orders\n"
                        + "GROUP BY user_id\n"
                        + "ORDER BY user_id");

        result.print();
    }
}
