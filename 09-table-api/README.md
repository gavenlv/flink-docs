# 第 09 章 Table API 与 SQL 进阶

> 所属阶段：阶段二 · 核心能力 ｜ 难度：⭐⭐⭐ ｜ 前置章节：[第 05 章 Flink SQL 入门](../05-sql-basics/README.md)、[第 06 章 时间语义、Watermark 与窗口](../06-time-watermark/README.md)、[第 07 章 状态管理](../07-state/README.md)

## 学习目标

学完本章，你将能够：

- 掌握 `TableEnvironment` 与 `StreamTableEnvironment`，完成 Table API 与 SQL 互转
- 掌握 DataStream 与 Table 互转，理解 `toDataStream`、`toChangelogStream`、`fromChangelogStream`
- 理解动态表、连续查询与 Changelog 语义，了解 Flink 2.3 的 `FROM_CHANGELOG` / `TO_CHANGELOG`
- 掌握 Regular Join、Interval Join、Temporal Join、Lookup Join 的原理、状态特征与适用场景
- 掌握窗口 TVF 聚合、窗口 TopN 与去重查询的写法
- 了解 Materialized Table（物化表）的概念与用途
- 掌握 ScalarFunction、TableFunction、AggregateFunction、TableAggregateFunction 及注册方式

## 本章导读

Flink SQL 入门阶段掌握了 DDL、DML、内置函数与基本查询。真实业务中查询会迅速变复杂：订单流关联用户维表与商品维表、实时大屏计算窗口 TopN、CDC 数据去重、结果流转成 DataStream 做自定义处理、把重复逻辑封装成 UDF。Table API 与 SQL 共享同一套 Planner 和执行引擎：SQL 适合声明式表达，Table API 适合在 Java 中编程式组合，两者可以自由互转。本章围绕“动态表 + 连续查询 + Changelog”模型，讲清四类 Join、窗口 TVF、TopN、去重、Changelog 转换、物化表与 UDF。

```mermaid
flowchart LR
    S["数据流<br/>INSERT / UPDATE / DELETE"] --> DT["动态表<br/>Dynamic Table"]
    DT --> CQ["连续查询<br/>Continuous Query"]
    CQ --> RT["结果动态表"]
    RT --> CH["Changelog 流<br/>+I / -U / +U / -D"]
    CH --> DS["DataStream / 外部 Sink"]
    DS -.->|"fromChangelogStream / FROM_CHANGELOG"| DT
```

## 一、Table API 与 SQL 编程模型

| 环境 | 创建方式 | 能力 | 适用场景 |
| --- | --- | --- | --- |
| `TableEnvironment` | `TableEnvironment.create(EnvironmentSettings.inBatchMode())` 或 `inStreamingMode()` | SQL / Table API、Catalog、UDF 注册、`executeSql`、`sqlQuery` | 纯 SQL / Table API 作业 |
| `StreamTableEnvironment` | `StreamTableEnvironment.create(env, settings)` | 继承 `TableEnvironment`，额外提供 DataStream 与 Table 互转 | 需要与 DataStream 转换的流作业 |

`EnvironmentSettings.inBatchMode()` 与 `inStreamingMode()` 决定执行模式：批模式处理完有界输入即结束并输出最终结果；流模式持续运行，聚合、去重等算子输出 changelog。

```java
TableEnvironment tEnv = TableEnvironment.create(EnvironmentSettings.inBatchMode());

Table users = tEnv.fromValues(
        DataTypes.ROW(
                DataTypes.FIELD("user_id", DataTypes.BIGINT()),
                DataTypes.FIELD("name", DataTypes.STRING()),
                DataTypes.FIELD("city", DataTypes.STRING())),
        Row.of(1L, "Alice", "Shanghai"),
        Row.of(2L, "Bob", "Beijing"));
tEnv.createTemporaryView("users", users);

tEnv.executeSql("SELECT city, COUNT(*) AS cnt FROM users GROUP BY city").print();
Table result = tEnv.sqlQuery("SELECT name FROM users WHERE user_id = 1");
```

| API | 作用 |
| --- | --- |
| `fromValues(DataTypes.ROW(...), Row.of(...))` | 用内联数据构造表，适合测试与维表模拟 |
| `createTemporaryView("name", table)` | 把 Table 注册为临时视图，供 SQL 引用 |
| `sqlQuery(sql)` | 执行 SELECT，返回 `Table` |
| `executeSql(sql)` | 执行 DDL / DML / SELECT，返回 `TableResult`；`print()` 打印结果 |
| `Table.executeInsert()` | 将结果表写入已注册的 Sink 表 |

Table API 与 SQL 可自由混用：`sqlQuery(...).filter($("category").isEqual("phone")).select(...)` 后注册为视图再用 SQL 查询；`$("field")` 需要静态导入 `org.apache.flink.table.api.Expressions.*`。

### DataStream 与 Table 互转

| 方向 | API | 说明 |
| --- | --- | --- |
| DataStream → Table | `fromDataStream(stream, ...)` | 把 DataStream 视为 append-only 表（仅插入语义） |
| DataStream → Table | `fromChangelogStream(stream, schema, ...)` | 按 `RowKind` 把流解释为带更新/删除的 changelog 表 |
| Table → DataStream | `toDataStream(table, ...)` | 要求结果是 append-only；对更新流会失败或不满足语义 |
| Table → DataStream | `toChangelogStream(table, ...)` | 把结果表转换为携带 `RowKind` 的 changelog 流，适用于聚合、去重、Join 等更新结果 |

```java
StreamTableEnvironment tEnv = StreamTableEnvironment.create(env);
Table table = tEnv.fromDataStream(ds, $("user"), $("amount"));
DataStream<Row> changelog = tEnv.toChangelogStream(
        table.groupBy($("user")).select($("user"), $("amount").sum()));
```

### 动态表、连续查询与 Changelog

动态表随时间变化，插入、更新、删除都会改变表内容；连续查询在动态表上持续运行，输入变化触发结果更新，结果本身也是动态表，其变更以 changelog 表示：

| RowKind | 前缀 | 含义 |
| --- | --- | --- |
| `INSERT` | `+I` | 插入一条新记录 |
| `UPDATE_BEFORE` | `-U` | 撤回更新前的旧值 |
| `UPDATE_AFTER` | `+U` | 输出更新后的新值 |
| `DELETE` | `-D` | 删除一条记录 |

- **Append-only**：`SELECT`、过滤、窗口聚合等只追加结果的查询；
- **Retract**：普通 `GROUP BY` 聚合，更新时先 `-U` 再 `+U`；
- **Upsert**：带主键的聚合或去重，按主键更新，可转换为 upsert 流。

**`FROM_CHANGELOG` / `TO_CHANGELOG`**：Flink 2.3 新增的显式 changelog 转换能力。`FROM_CHANGELOG` 把带变更类型的输入（如上游 CDC 或 changelog 数据）解释为 changelog 表，使后续查询按更新语义处理；`TO_CHANGELOG` 把查询结果显式转换为 changelog 形式输出，便于下游按 `+I/-U/+U/-D` 消费。它们与 DataStream 侧的 `fromChangelogStream` / `toChangelogStream` 思想一致，具体函数签名与语法以 Flink 2.3 官方文档为准。

## 二、Join 类型详解

| Join 类型 | 语法特征 | 输入要求 | 状态特征 | 结果更新 | 适用场景 |
| --- | --- | --- | --- | --- | --- |
| Regular Join | 普通 `JOIN` / `LEFT` / `RIGHT` / `FULL JOIN` | 无特殊要求 | 两侧历史数据都保留，状态随数据增长 | 任一侧新数据都可能更新结果 | 有界批数据、维度变化少、可接受状态 TTL |
| Interval Join | `WHERE` 中带时间区间条件 | 两侧都需要时间属性 | 状态按时间区间清理，有界 | 通常为追加结果 | 订单与支付/物流在时间窗口内关联 |
| Temporal Join | `FOR SYSTEM_TIME AS OF` 关联版本化表 | 右表需主键；事件时间版本化表还需时间属性与 Watermark | 右表保留版本历史，左表逐条关联 | 事件时间结果确定；处理时间取最新版本 | 汇率、价格、维表历史版本关联 |
| Lookup Join | `FOR SYSTEM_TIME AS OF` 关联外部维表 | 左表有处理时间属性；右表连接器支持 lookup | 状态较小，依赖外部维表 | 每条事件查询一次外部系统 | 用户、商品等外部维表实时补全 |

```mermaid
flowchart TB
    J["SQL Join 选择"] --> R["Regular Join<br/>INNER / LEFT / RIGHT / FULL"]
    J --> I["Interval Join<br/>时间区间约束"]
    J --> T["Temporal Join<br/>FOR SYSTEM_TIME AS OF"]
    J --> L["Lookup Join<br/>外部维表查询"]
    R --> R1["双流状态长期保留<br/>结果会更新"]
    I --> I1["状态按时间范围清理<br/>需时间属性"]
    T --> T1["右表版本化<br/>事件时间取历史版本 / 处理时间取最新"]
    L --> L1["处理时间触发<br/>每条事件查询外部维表<br/>可配缓存/异步"]
```

### 1. Regular Join

```sql
SELECT u.name, u.city, o.order_id, o.amount
FROM orders o JOIN users u ON o.user_id = u.user_id;
```

内连接只输出匹配成功的记录；左连接保留左表全部记录，右表缺失补 `NULL`。流模式下两侧都要保存历史数据：左表新数据会匹配右表历史，右表新数据也会匹配左表历史，因此结果可能产生更新（retract/upsert）。状态没有天然边界，必须通过 `table.exec.state.ttl`、业务过滤条件或改用 Interval/Temporal/Lookup Join 控制状态规模；批模式下就是普通 SQL Join。

### 2. Interval Join

```sql
SELECT o.order_id, s.shipment_id
FROM orders o, shipments s
WHERE o.order_id = s.order_id
  AND s.ship_time BETWEEN o.order_time - INTERVAL '1' HOUR
                      AND o.order_time + INTERVAL '1' HOUR;
```

在等值关联基础上增加时间区间约束，只关联时间差落在闭区间内的记录。两侧必须提供时间属性（事件时间列并声明 Watermark，或处理时间列）；状态只需保留区间内数据，Watermark 推进后过期数据被清理，状态有界。适合“订单支付超时”“下单后 1 小时内发货”等场景，是流式时间关联的首选。

### 3. Temporal Join（时态表关联）

右表被视为**版本化表**，Flink 根据左表时间属性取右表对应时刻的版本。

**事件时间 Temporal Join**：右表需要主键、事件时间属性与 Watermark，按左表事件时间查找右表历史版本，结果确定、可重放，适合汇率、价格等场景。

```sql
SELECT o.order_id, o.amount, r.rate
FROM orders o
JOIN exchange_rates FOR SYSTEM_TIME AS OF o.order_time AS r
  ON o.currency = r.currency;
```

**处理时间 Temporal Join**：右表是普通表（通常是不断更新的维表），按处理时刻取右表最新版本，结果依赖到达顺序。

```sql
SELECT o.order_id, u.name
FROM orders o
JOIN users FOR SYSTEM_TIME AS OF o.proc_time AS u
  ON o.user_id = u.user_id;
```

右表必须有主键（`PRIMARY KEY ... NOT ENFORCED`）；支持 `LEFT JOIN` 语义（以官方文档为准），维表缺失时可保留左表记录。

### 4. Lookup Join（维表关联）

Lookup Join 在流处理中逐条查询外部维表，通常用于 MySQL、JDBC、HBase 等外部存储：

```sql
SELECT o.order_id, u.name, u.city
FROM orders o
JOIN users FOR SYSTEM_TIME AS OF o.proc_time AS u
  ON o.user_id = u.user_id;
```

其中 `users` 是通过连接器定义的外部表且支持 lookup 能力；左表 `orders` 需要处理时间属性（如 `proc_time AS PROCTIME()`）。原理与优化：

1. Planner 将查询转换为 LookupJoin 算子；每条左表记录到达时，用关联键构造请求访问外部维表，取回结果并输出；
2. 为避免每条记录都打外部存储，连接器通常支持**缓存**（最大缓存行数与 TTL）与**异步查询**（并发请求，降低等待）；
3. 外部维表不可用时结果可能缺失或延迟，需要配置重试、超时与降级策略；
4. Lookup Join 只支持处理时间语义（左表处理时间列），不适用于事件时间历史版本关联。

```mermaid
flowchart LR
    O["左表：订单流<br/>（含 PROCTIME）"] --> LJ["LookupJoin 算子<br/>每条记录构造一次查询"]
    LJ -->|"缓存命中"| C["维表缓存<br/>最大行数 + TTL"]
    LJ -->|"缓存未命中 / 异步查询"| EXT["外部维表<br/>MySQL / JDBC / HBase"]
    EXT --> C
    C --> R["关联结果输出"]
    LJ --> R
```

> **JDBC 连接器版本提示**：截至本课程编写时，官方 `flink-connector-jdbc` 最新发布线对应 Flink 1.20，Flink 2.x 的 JDBC 连接器兼容性请以官方下载页与版本说明为准。本课程不提供依赖 JDBC 的可运行实验，Lookup Join 以原理、概念与 SQL 写法为主；实际项目使用前请先确认连接器与 Flink 2.3.1 的版本匹配关系。

## 三、窗口 TVF、TopN 与去重

窗口 TVF 把表按时间切分，返回 `window_start`、`window_end` 与原始列，外层再按窗口和维度聚合：

```sql
SELECT window_start, window_end, category, SUM(amount) AS total_amount
FROM TABLE(TUMBLE(TABLE orders, DESCRIPTOR(order_time), INTERVAL '10' SECOND))
GROUP BY window_start, window_end, category;
```

| TVF | 参数 | 说明 |
| --- | --- | --- |
| `TUMBLE` | `(TABLE t, DESCRIPTOR(ts), size)` | 滚动窗口 |
| `HOP` | `(TABLE t, DESCRIPTOR(ts), slide, size)` | 滑动窗口 |
| `CUMULATE` | `(TABLE t, DESCRIPTOR(ts), step, max_size)` | 累积窗口 |
| `SESSION` | `(TABLE t, DESCRIPTOR(ts), gap)` | 会话窗口 |

窗口 TVF 需要事件时间列与 Watermark；流模式下窗口在 Watermark 越过窗口结束时间后输出，Watermark 之后的迟到数据默认丢弃。

### 窗口 TopN

TopN 用 `ROW_NUMBER() OVER (PARTITION BY ... ORDER BY ...)` 实现，窗口 TopN 的典型写法是“窗口聚合 + 排名过滤”：

```sql
SELECT window_start, window_end, category, total_amount, rn
FROM (
    SELECT window_start, window_end, category, total_amount,
           ROW_NUMBER() OVER (
               PARTITION BY window_start, window_end
               ORDER BY total_amount DESC) AS rn
    FROM (
        SELECT window_start, window_end, category, SUM(amount) AS total_amount
        FROM TABLE(TUMBLE(TABLE orders, DESCRIPTOR(order_time), INTERVAL '10' SECOND))
        GROUP BY window_start, window_end, category
    )
) WHERE rn <= 2;
```

```mermaid
flowchart LR
    W["窗口 TVF<br/>TUMBLE / HOP / CUMULATE / SESSION"] --> AGG["窗口聚合<br/>GROUP BY window_start, window_end, dim"]
    AGG --> RN["ROW_NUMBER() OVER<br/>PARTITION BY window_start, window_end<br/>ORDER BY metric DESC"]
    RN --> F["WHERE rn <= N"]
    F --> S["输出 TopN 结果"]
```

要点：`PARTITION BY` 必须包含窗口起止时间，否则会变成全局排名；Flink 对窗口 TopN 有专门优化，按窗口维护排名状态，具体计划可用 `EXPLAIN` 查看；流模式下 TopN 结果可能随新数据更新（`-U/+U`），Sink 需支持更新或使用 upsert 表；非窗口的全局 TopN 状态随 key 数量增长，应设置 `table.exec.state.ttl` 或配合窗口使用。

### 去重

去重同样基于 `ROW_NUMBER()`，保留每个 key 的第一条或最新一条：

```sql
SELECT order_id, user_id, amount, update_time
FROM (
    SELECT order_id, user_id, amount, update_time,
           ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY update_time DESC) AS rn
    FROM orders
) WHERE rn = 1;
```

保留第一条用 `ORDER BY update_time ASC`，保留最新一条用 `DESC`。流模式下去重算子为每个 key 维护状态，状态随 key 基数增长，应配合 `table.exec.state.ttl`；批模式下就是普通窗口函数查询。本仓库 [02-dedup-row-number.sql](../sql-labs/07-state/02-dedup-row-number.sql) 演示了批模式去重。

## 四、Materialized Table（物化表）

Materialized Table 是 Flink 2.x 引入的声明式物化表能力，面向流批一体的数仓分层与实时报表场景：在 Catalog 中定义物化表，声明查询逻辑、Schema、主键/分区与刷新策略；Flink 根据刷新策略管理底层流作业或批作业，自动完成结果的持续刷新或按需刷新；用户不再需要手工维护“流作业 + 调度 + 重跑”的组合，降低 ODS → DWD → DWS → ADS 各层的运维成本。它适合结果需要被多次查询、对新鲜度有明确要求的场景；一次性复杂流处理仍可直接使用 Flink SQL 流作业。具体 DDL 语法、刷新模式与支持的 Catalog 在 2.x 各版本中仍在演进，请以 Flink 2.3 官方文档的 Materialized Table 章节为准。

## 五、自定义函数（UDF）

| 类型 | 基类 | 输入输出 | 典型方法 | 典型场景 |
| --- | --- | --- | --- | --- |
| 标量函数（UDF） | `ScalarFunction` | 一行输入 → 一个值 | `eval(...)` | 手机号脱敏、金额格式化 |
| 表值函数（UDTF） | `TableFunction<T>` | 一行输入 → 多行输出 | `eval(...)` + `collect(...)` | 拆分标签、展开数组、JSON 转多行 |
| 聚合函数（UDAF） | `AggregateFunction` | 多行输入 → 一个值 | `createAccumulator`、`accumulate`、`merge`、`getValue` | 自定义平均值、加权统计 |
| 表聚合函数（UDTAF） | `TableAggregateFunction` | 多行输入 → 多行输出 | `accumulate`、`emitValue` / `emitUpdateWithRetract` | 分组内 TopN、一次输出多个指标 |

```java
// 注册为临时系统函数（当前会话有效，无需指定 Catalog）
tEnv.createTemporarySystemFunction("mask_phone", MaskPhoneFunction.class);
tEnv.createTemporarySystemFunction("split_tags", SplitFunction.class);

tEnv.executeSql("SELECT user_id, mask_phone(phone) AS masked_phone FROM users");
tEnv.executeSql("SELECT u.user_id, t.tag FROM users u, "
        + "LATERAL TABLE(split_tags(u.tags)) AS t(tag)");
```

要点：`createTemporarySystemFunction(name, Class)` 注册的函数在当前 SQL 会话中全局可用；`createTemporaryFunction(name, Class)` 注册到当前 Catalog 与数据库。UDF 类需要是 `public` 且可序列化，通常定义为静态内部类或独立类；表值函数通过 `LATERAL TABLE(func(col)) AS t(alias)` 使用，别名列数与 `collect` 类型对应；复杂类型用 `@DataTypeHint`、`@FunctionHint` 显式声明返回类型，避免推断失败；聚合函数在流模式下可能涉及撤回，需要按查询语义实现 `retract` 与 `merge`；UDF 应尽量无状态、轻量，重量级资源在生命周期方法中初始化并关闭，具体签名以当前版本文档为准。

## 六、原理深入

**SQL 到执行计划**：Table API 与 SQL 都经过基于 Calcite 的 Planner：解析 → 校验表/列/函数 → 逻辑计划（谓词下推、列裁剪）→ 批/流物理计划（HashJoin、IntervalJoin、LookupJoin、WindowAggregate、WindowRank 等）→ DataStream Transformation 提交执行。批模式可能使用排序、哈希聚合；流模式下聚合、Join、去重等算子需要维护状态并输出 changelog。

**Changelog 与状态算子**：`SELECT` / `WHERE` 保持输入 changelog 语义；普通 `GROUP BY` 聚合维护每个 key 的累加状态，更新时输出 `-U/+U`；带主键的聚合或去重可产生 upsert 流；窗口 TVF 按窗口与 key 维护状态，Watermark 触发后输出。`toChangelogStream` 保留 `RowKind` 到 DataStream，`toDataStream` 只适用于 append-only 结果；`fromChangelogStream` 读取 `RowKind` 构建更新表，`fromDataStream` 把流当作纯追加表。

**Join 的状态与执行**：Regular Join 维护左右两侧状态，任一侧新记录都会探测另一侧并输出匹配结果，状态不会自动过期；Interval Join 利用时间区间约束，只保留区间内数据，Watermark 推进后清理过期状态，输出通常为追加结果；Temporal Join 右表版本化，按左表时间在版本状态中查找对应版本，事件时间版本化表依赖 Watermark 与主键，处理时间 Temporal Join 取当前最新版本；Lookup Join 不缓存完整维表到 Flink 状态，而是逐条查询外部系统，缓存（最大行数 + TTL）与异步查询是降低外部存储压力、提高吞吐的关键，缓存 TTL 与维表一致性之间存在权衡。

**UDF 执行**：UDF 在算子实例中按行调用，Planner 把 UDF 调用嵌入生成的算子中；每个并行子任务独立创建实例，方法调用可能在不同 key 之间复用同一实例，因此 UDF 应线程安全、避免依赖跨 key 的可变实例字段；需要按 key 维护状态时应使用 Keyed State 或聚合函数，而不是在 UDF 中自行缓存。类型推断结果影响序列化与执行计划，显式类型注解可减少运行时类型转换错误。

## 七、动手实验

先启动本地环境：

```bash
cd docker
docker compose up -d
```

### 实验 1：SQL 多表 Join（INNER JOIN / LEFT JOIN）

脚本：[01-joins.sql](../sql-labs/09-table-api/01-joins.sql)

```bash
docker compose exec -T jobmanager ./bin/sql-client.sh -f /opt/sql-labs/09-table-api/01-joins.sql
```

脚本使用 `VALUES` 构造 `orders` 与 `users` 两张临时视图，批模式与 `tableau` 模式下直接输出。INNER JOIN 只保留能匹配用户的订单（`user_id=4` 的 1004 被过滤）：

```text
name=Alice, city=Shanghai, order_id=1001, amount=6999.00
name=Alice, city=Shanghai, order_id=1002, amount=39.00
name=Bob,   city=Beijing,  order_id=1003, amount=59.00
```

LEFT JOIN 保留所有订单，1004 的用户信息补 NULL：

```text
order_id=1001, name=Alice, city=Shanghai, amount=6999.00
order_id=1002, name=Alice, city=Shanghai, amount=39.00
order_id=1003, name=Bob,   city=Beijing,  amount=59.00
order_id=1004, name=null,  city=null,     amount=120.00
```

### 实验 2：SQL 窗口 TopN

脚本：[02-window-topn.sql](../sql-labs/09-table-api/02-window-topn.sql)

```bash
docker compose exec -T jobmanager ./bin/sql-client.sh -f /opt/sql-labs/09-table-api/02-window-topn.sql
docker compose logs -f taskmanager | grep -E '\+I\[|\+U\[|\-U\['
```

脚本生成 60 条订单数据（每秒 60 条，`order_time` 随机分布在最近 20 秒），使用 10 秒滚动窗口按品类汇总销售额，再按 `(window_start, window_end)` 分区、按 `total_amount` 降序排名，过滤 `rn <= 2`。日志中输出每个窗口销售额前 2 的品类，格式类似（数据随机，仅示意）：

```text
+I[2026-12-19T14:30:00.000, 2026-12-19T14:30:10.000, a1b, 1250.00, 1]
```
`datagen` 设置了 `number-of-rows`，读取结束后 Source 发出最大 Watermark，窗口全部触发，作业自动结束。

### 实验 3：Java Table API Join 与聚合

代码：[TableApiJoinJob.java](../java-labs/src/main/java/com/flinkdocs/ch09/TableApiJoinJob.java)

```bash
cd java-labs
mvn -q compile exec:exec -Dexec.mainClass=com.flinkdocs.ch09.TableApiJoinJob
```

预期输出为两张 tableau 结果表（边框样式可能因版本略有差异）。第一张为内连接后按用户汇总订单数与金额（按总金额降序）：

```text
name=Alice, city=Shanghai, order_cnt=2, total_amount=7038.0
name=Bob,   city=Beijing,  order_cnt=1, total_amount=59.0
```

第二张为左连接保留所有订单，`user_id=4` 的用户信息为 NULL：

```text
order_id=1001, name=Alice, amount=6999.0
order_id=1002, name=Alice, amount=39.0
order_id=1003, name=Bob,   amount=59.0
order_id=1004, name=null,  amount=120.0
```

### 实验 4：Java 自定义函数（ScalarFunction + TableFunction）

代码：[UdfJob.java](../java-labs/src/main/java/com/flinkdocs/ch09/UdfJob.java)，测试：[UdfJobTest.java](../java-labs/src/test/java/com/flinkdocs/ch09/UdfJobTest.java)

```bash
cd java-labs
mvn -q compile exec:exec -Dexec.mainClass=com.flinkdocs.ch09.UdfJob
mvn -q test -Dtest=UdfJobTest
```

预期输出：

```text
user_id=1, name=Alice, masked_phone=138****5678
user_id=2, name=Bob,   masked_phone=139****4321
user_id=1, tag=vip
user_id=1, tag=new
user_id=2, tag=old
```

`MaskPhoneFunction` 继承 `ScalarFunction`，`eval(String)` 返回脱敏后的手机号；`SplitFunction` 继承 `TableFunction<String>`，通过 `collect(...)` 输出多行标签，SQL 中配合 `LATERAL TABLE(split_tags(u.tags)) AS t(tag)` 使用。

### 提交到 Docker 集群

```bash
cd java-labs && mvn -q clean package -DskipTests
cd ../docker && docker compose exec jobmanager ./bin/flink run \
  -c com.flinkdocs.ch09.TableApiJoinJob \
  /opt/flink/java-labs/target/flink-labs-1.0.0.jar
```

## 八、最佳实践与进阶技巧

1. **流式关联优先选择有界状态方案**：能用 Interval Join、Temporal Join 或 Lookup Join 表达的，尽量不要用无界 Regular Join；必须使用时设置 `table.exec.state.ttl` 并过滤无效数据。
2. **Temporal Join 明确时间语义**：需要历史版本、结果可重放时使用事件时间 Temporal Join；只关心最新维表值时使用处理时间 Temporal Join 或 Lookup Join。
3. **Lookup Join 做好缓存与降级**：根据维表更新频率设置缓存行数与 TTL，评估异步查询；对外部存储超时、重试与不可用场景设计降级策略，并确认连接器与 Flink 2.3.1 的版本兼容性。
4. **TopN 与去重必须带分区与 TTL**：窗口 TopN 的 `PARTITION BY` 要包含窗口起止时间；全局 TopN 与去重关注 key 基数，设置 `table.exec.state.ttl` 或限制时间范围。
5. **用 `EXPLAIN` 检查执行计划**：查看物理算子（如 LookupJoin、IntervalJoin、WindowAggregate、WindowRank），确认没有意外的全量状态算子或数据倾斜风险。
6. **UDF 保持轻量与类型明确**：优先使用内置函数；自定义 UDF 使用 `@DataTypeHint` / `@FunctionHint` 显式声明类型，避免持有大对象或跨 key 可变状态，并编写单元测试。
7. **批模式先验证逻辑**：Join、TopN、去重逻辑先用批模式与 `VALUES` 数据验证正确性，再切到流模式验证更新语义与状态行为；Table 与 DataStream 互转时更新流使用 `toChangelogStream` / `fromChangelogStream`。

## 九、常见坑与排查

| 现象 | 可能原因 | 排查与处理 |
| --- | --- | --- |
| Regular Join 状态持续膨胀、Checkpoint 变慢 | 两侧历史数据全部保留，key 基数大且无 TTL | 设置 `table.exec.state.ttl`；增加时间过滤；改用 Interval Join、Temporal Join 或 Lookup Join |
| 事件时间 Temporal Join 报错，提示缺少主键或时间属性 | 右表未声明 `PRIMARY KEY`，或没有事件时间列与 Watermark | 在右表 DDL 中声明主键与 `WATERMARK FOR`；确认左表使用事件时间列做 `FOR SYSTEM_TIME AS OF` |
| Lookup Join 报不支持 lookup 或连接器类找不到 | 外部表连接器不支持 lookup；Flink 2.x 缺少匹配版本的连接器（如 JDBC） | 查阅连接器文档确认 lookup 能力与版本兼容性；Flink 2.x 使用 JDBC 前核对官方下载页 |
| 窗口 TopN 结果不符合预期 | `PARTITION BY` 漏掉窗口起止时间；窗口 TVF 的 `DESCRIPTOR` 列或 Watermark 定义错误 | 检查 `PARTITION BY window_start, window_end`；确认事件时间列类型与 Watermark；用 `EXPLAIN` 查看计划 |
| 流式 TopN / 去重结果出现 `-U/+U`，Sink 写入失败 | 下游 Sink 只支持追加，不支持更新 | 使用支持 upsert/changelog 的 Sink，或在写入前按主键合并；确认结果表主键定义 |
| `toDataStream` 转换更新表报错，或 `fromDataStream` 构造的表无法更新 | `toDataStream` 只适合追加结果；`fromDataStream` 把流视为 append-only，没有 changelog 语义 | 更新流改用 `toChangelogStream`；输入更新流改用 `fromChangelogStream` 并指定 Schema、主键与正确的 `RowKind` |
| UDF 报类型推断失败或序列化异常 | 返回类型复杂、使用了匿名类或非静态内部类、方法签名不明确 | 使用 `@DataTypeHint` / `@FunctionHint`；将 UDF 定义为 public 静态类；避免依赖外部不可序列化对象 |
| `LATERAL TABLE` 报列别名不匹配 | 表值函数输出列数与 `AS t(...)` 别名数量不一致 | 核对 `TableFunction` 的 `collect` 类型与 SQL 中的列别名；多列输出使用 `Row` 或 `@FunctionHint` |
| `TableEnvironment` 上找不到 DataStream 转换方法 | 使用了 `TableEnvironment` 而非 `StreamTableEnvironment` | 创建 `StreamTableEnvironment` 后再调用 `fromDataStream` / `toChangelogStream` |

## 十、本章小结

- `TableEnvironment` 适合纯 SQL / Table API 作业；需要 DataStream 与 Table 互转时使用 `StreamTableEnvironment`；Table API 与 SQL 共享 Planner，可自由互转，`EnvironmentSettings.inBatchMode()` / `inStreamingMode()` 决定执行模式。
- 动态表与连续查询是 Flink SQL 的核心模型，结果以 changelog 表示：`+I`、`-U`、`+U`、`-D`；更新结果用 `toChangelogStream` / `fromChangelogStream` 转换；Flink 2.3 新增 `FROM_CHANGELOG` / `TO_CHANGELOG` 用于显式 changelog 转换，具体语法以官方文档为准。
- Join 类型各有适用场景：Regular Join 状态无界；Interval Join 按时间范围清理状态；Temporal Join 关联版本化表；Lookup Join 逐条查询外部维表，需关注缓存、异步与连接器兼容性。
- 窗口 TVF 聚合、窗口 TopN 与去重都以 `ROW_NUMBER()` 与状态为基础；流模式下关注更新语义与状态 TTL；Materialized Table 是 Flink 2.x 的声明式物化表能力，适合数仓分层与持续刷新场景，语法细节以官方文档为准。
- UDF 分为 `ScalarFunction`、`TableFunction`、`AggregateFunction`、`TableAggregateFunction`，通过 `createTemporarySystemFunction` 等方式注册；表值函数配合 `LATERAL TABLE` 展开多行。

## 十一、自测题

1. **选择题**：下列关于 Join 类型的说法，错误的是？
   A. Regular Join 在流模式下两侧状态会持续保留，需要 TTL 或业务约束控制
   B. Interval Join 需要两侧都有时间属性，状态可按时间范围清理
   C. Lookup Join 支持事件时间语义，可按左表事件时间查询维表历史版本
   D. Temporal Join 右表需要主键，事件时间 Temporal Join 还需要时间属性与 Watermark
2. **简答题**：说明 `toDataStream` 与 `toChangelogStream` 的区别，什么情况下必须使用 `toChangelogStream`？
3. **简答题**：窗口 TopN 的 `ROW_NUMBER()` 中 `PARTITION BY` 为什么要包含 `window_start` 与 `window_end`？如果遗漏会怎样？
4. **简答题**：Lookup Join 的原理是什么？缓存与异步查询分别解决什么问题？在 Flink 2.x 中使用 JDBC 连接器需要注意什么？
5. **操作题**：参考 `UdfJob`，说明如何注册一个标量函数并在 SQL 中调用；如果要实现“一行输入展开为多行”，应选择哪种 UDF，SQL 中如何调用？

<details>
<summary>参考答案</summary>

1. **C**。Lookup Join 只支持处理时间语义（左表 `PROCTIME()`），按处理时刻查询外部维表，不能按事件时间查询历史版本；历史版本关联应使用事件时间 Temporal Join。
2. `toDataStream` 把 Table 转换为 DataStream，适用于 append-only（仅插入）的结果；`toChangelogStream` 保留结果的 `RowKind`（`+I/-U/+U/-D`），适用于聚合、去重、Join 等会产生更新的结果表。当查询结果包含更新或删除语义时，必须使用 `toChangelogStream`，否则会报错或丢失更新语义。
3. 窗口 TopN 是“每个窗口内”的排名，`PARTITION BY window_start, window_end` 让每个窗口独立排名；如果遗漏窗口列，就会变成跨所有窗口的全局排名，同一品类在不同窗口的结果会互相竞争，TopN 结果错误，且状态会持续增长。
4. Lookup Join 在处理每条左表记录时，用关联键构造查询访问外部维表并取回结果；缓存（最大行数、TTL）减少对同一 key 的重复查询、降低外部存储压力；异步查询允许并发请求外部系统，降低单条查询等待、提高吞吐。Flink 2.x 使用 JDBC 连接器前需核对官方下载页与版本兼容性（截至课程编写时官方 flink-connector-jdbc 最新发布线对应 Flink 1.20），确认连接器支持 lookup 及所需缓存/异步配置。
5. 定义 `public static class Xxx extends ScalarFunction` 并实现 `eval(...)`，通过 `tEnv.createTemporarySystemFunction("func_name", Xxx.class)` 注册，在 SQL 中直接调用 `func_name(col)`。一行展开为多行应使用 `TableFunction<T>`（UDTF），在 `eval` 中多次调用 `collect(...)`，SQL 中通过 `LATERAL TABLE(func(col)) AS t(alias)` 调用。

</details>

## 十二、官方参考

- Flink 2.3 文档 · Table API & SQL 概览：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/table/common/>
- Flink 2.3 文档 · Joins：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/table/sql/queries/joins/>
- Flink 2.3 文档 · 窗口 TVF：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/table/sql/queries/window-tvf/>
- Flink 2.3 文档 · Top-N：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/table/sql/queries/topn/>
- Flink 2.3 文档 · 自定义函数：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/table/functions/udfs/>
