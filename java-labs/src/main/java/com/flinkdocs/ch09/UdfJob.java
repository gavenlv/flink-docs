package com.flinkdocs.ch09;

import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.functions.ScalarFunction;
import org.apache.flink.table.functions.TableFunction;
import org.apache.flink.types.Row;

/**
 * 第 09 章 · 自定义函数（UDF）示例：ScalarFunction（标量函数）与 TableFunction（表值函数）。
 *
 * <p>运行：mvn -q compile exec:exec -Dexec.mainClass=com.flinkdocs.ch09.UdfJob
 */
public class UdfJob {

    /** 标量函数：手机号脱敏，输入一行输出一个值。 */
    public static class MaskPhoneFunction extends ScalarFunction {
        public String eval(String phone) {
            if (phone == null || phone.length() < 7) {
                return "***";
            }
            return phone.substring(0, 3) + "****" + phone.substring(phone.length() - 4);
        }
    }

    /** 表值函数（UDTF）：将逗号分隔的标签拆成多行，输入一行输出多行。 */
    public static class SplitFunction extends TableFunction<String> {
        public void eval(String text) {
            if (text == null || text.isEmpty()) {
                return;
            }
            for (String part : text.split(",")) {
                collect(part.trim());
            }
        }
    }

    public static void main(String[] args) {
        TableEnvironment tEnv = TableEnvironment.create(EnvironmentSettings.inBatchMode());
        tEnv.createTemporarySystemFunction("mask_phone", MaskPhoneFunction.class);
        tEnv.createTemporarySystemFunction("split_tags", SplitFunction.class);

        Table users = tEnv.fromValues(
                DataTypes.ROW(
                        DataTypes.FIELD("user_id", DataTypes.BIGINT()),
                        DataTypes.FIELD("name", DataTypes.STRING()),
                        DataTypes.FIELD("phone", DataTypes.STRING()),
                        DataTypes.FIELD("tags", DataTypes.STRING())),
                Row.of(1L, "Alice", "13812345678", "vip,new"),
                Row.of(2L, "Bob", "13987654321", "old"));
        tEnv.createTemporaryView("users", users);

        // 标量函数调用
        tEnv.executeSql("SELECT user_id, name, mask_phone(phone) AS masked_phone FROM users").print();

        // 表值函数配合 LATERAL TABLE 展开
        tEnv.executeSql("SELECT u.user_id, t.tag\n"
                + "FROM users u,\n"
                + "LATERAL TABLE(split_tags(u.tags)) AS t(tag)").print();
    }
}
