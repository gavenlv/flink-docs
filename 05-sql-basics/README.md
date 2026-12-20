# 第 05 章 Flink SQL 入门

> 所属阶段：阶段一 · 入门筑基 ｜ 难度：⭐⭐ ｜ 前置章节：[第 03 章 环境搭建与快速上手](../03-quickstart/README.md)（建议同时学习 [第 04 章 DataStream API 基础](../04-datastream-basics/README.md)）｜ 下一章：[第 06 章 时间语义、Watermark 与窗口](../06-time-watermark/README.md)

## 学习目标

学完本章，你将能够：

- 熟练使用 SQL Client：交互式执行、`-f` 运行脚本、常用 `SET` 配置与三种结果展示模式
- 会写 DDL：定义表与连接器（datagen / print / kafka / filesystem）、计算列、Watermark、主键与时间属性
- 掌握 DML：`INSERT INTO`、`INSERT OVERWRITE`、`VALUES` 与 `SELECT` 查询，理解批/流模式下语句的行为差异
- 理解动态表、连续查询与流表二元性，能解释 Changelog 中 `+I`、`-U`、`+U`、`-D` 的含义
- 掌握常用内置函数（字符串、数学、条件、时间、类型转换、聚合）的使用
- 能对照 DataStream 算子理解 Flink SQL 的执行过程，独立完成“实时订单统计（按分钟、按品类）”SQL 练习

## 本章导读

第 04 章用 Java 代码完成了过滤、转换、聚合，你会发现同样的逻辑用 SQL 表达更简洁：一个 `WHERE` 就是 `filter`，一个 `GROUP BY` 就是 `keyBy + 聚合`。Flink SQL 是 Flink 官方推荐的“流批一体”开发方式——同一句 SQL，既可以在批模式下处理有界数据，也可以在流模式下常驻运行、持续输出更新结果。

但 Flink SQL 并不是“传统数据库 SQL 加了个流式开关”。在流模式下，表是**随时间变化的动态表**，查询是**永不结束的连续查询**，结果以 Changelog（变更日志）的形式不断输出。理解动态表、流表二元性与 Changelog，是学会 Flink SQL 的关键，也是第 06~09 章窗口、状态、Join 进阶的基础。

```mermaid
flowchart LR
    SQL["SQL 文本<br/>SELECT / INSERT / DDL"] --> Parser["解析与校验"]
    Parser --> Logical["逻辑计划<br/>（RelNode）"]
    Logical --> Optimizer["优化器<br/>（下推、裁剪、改写）"]
    Optimizer --> Physical["物理执行计划<br/>（算子与并行度）"]
    Physical --> JobGraph["JobGraph<br/>提交到集群执行"]
```

## 一、核心概念

### 1. SQL Client 的使用

SQL Client 是 Flink 自带的交互式 SQL 终端，本地实验环境通过 Docker 容器执行：

```bash
cd docker
# 非交互方式运行脚本
docker compose exec -T jobmanager ./bin/sql-client.sh -f /opt/sql-labs/05-sql-basics/01-ddl-and-dml.sql
# 交互方式
docker compose exec jobmanager ./bin/sql-client.sh
```

交互模式常用命令：

| 命令 | 说明 |
| --- | --- |
| `HELP;` | 查看所有命令与帮助 |
| `SHOW;` | 查看当前会话生效的配置 |
| `SET 'key' = 'value';` | 修改当前会话配置 |
| `EXPLAIN SELECT ...;` | 查看执行计划，调优时常用（第 12 章） |
| `QUIT;` 或 `Ctrl+D` | 退出 SQL Client |

常用会话配置：

| 配置项 | 常用取值 | 说明 |
| --- | --- | --- |
| `execution.runtime-mode` | `streaming` / `batch` | 执行模式：流模式常驻、批模式处理完有界数据后结束 |
| `sql-client.execution.result-mode` | `tableau` / `changelog` / `table` | 结果展示模式，决定如何显示查询结果 |
| `execution.attached` | `true` / `false` | 提交 `INSERT` 后客户端是否等待作业；`-f` 模式下可设为 `false` 后台运行 |
| `sql-client.execution.max-table-result.rows` | 整数 | 物化结果模式下客户端最多缓存的行数 |
| `pipeline.name` | 字符串 | 提交到集群的作业名称，便于在 Web UI 中识别 |

> 提示：流模式下带 `INSERT INTO` 的作业会持续运行。`-f` 模式下按 `Ctrl+C` 结束的是客户端进程，作业可能仍在集群中运行；可用 `docker compose exec jobmanager ./bin/flink list -r` 查看，并用 `./bin/flink cancel <job-id>` 取消。

### 2. DDL：定义表

Flink SQL 中的表分为**源表（Source）**与**目标表（Sink）**，统一用 `CREATE TABLE` 定义，通过 `WITH` 子句指定连接器与参数：

```sql
CREATE TABLE source_orders (
    order_id   BIGINT,
    user_id    STRING,
    price      DECIMAL(10, 2),
    quantity   INT,
    amount     AS price * quantity,          -- 计算列：金额 = 单价 × 数量
    order_time TIMESTAMP(3)
) WITH (
    'connector' = 'datagen',
    'number-of-rows' = '5'
);
```

DDL 的核心要素：

| 要素 | 写法示例 | 说明 |
| --- | --- | --- |
| 表类型 | `CREATE TABLE` / `CREATE TEMPORARY TABLE` | 临时表只在当前会话有效，避免多次运行脚本时表名冲突 |
| 存在性判断 | `CREATE TABLE IF NOT EXISTS ...` | 幂等建表，适合重复执行脚本 |
| 字段类型 | `BIGINT`、`STRING`、`DECIMAL(10, 2)`、`TIMESTAMP(3)`、`INT` | 需与连接器数据格式对应 |
| 计算列 | `amount AS price * quantity` | 由其他列推导，不存储；可简化查询与 DML |
| 主键 | `PRIMARY KEY (order_id) NOT ENFORCED` | Flink 不强制校验唯一性，主要用于优化器选择更新/ Upsert 写入策略 |
| 事件时间 | `WATERMARK FOR order_time AS order_time - INTERVAL '5' SECOND` | 声明事件时间列并定义 Watermark 生成表达式（第 06 章） |
| 处理时间 | `pt AS PROCTIME()` | 生成处理时间列，用于处理时间窗口或维表 Lookup Join |
| 连接器 | `'connector' = 'datagen' / 'print' / 'kafka' / 'filesystem'` | 决定数据从哪里读写，详细参数见第 10 章 |

**Kafka 连接表示例**（自定义镜像已预装 `flink-sql-connector-kafka-5.1.0-2.3.jar`）：

```sql
CREATE TABLE kafka_orders (
    order_id BIGINT, user_id STRING, amount DECIMAL(10, 2), order_time TIMESTAMP(3)
) WITH (
    'connector' = 'kafka',
    'topic' = 'orders',
    'properties.bootstrap.servers' = 'kafka:29092',
    'properties.group.id' = 'flink-sql-demo',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'json'
);
```

要点：容器内的 Flink 访问 Kafka 使用 `kafka:29092`（宿主机工具使用 `localhost:9092`）；`properties.group.id` 在 Source 中必填；`scan.startup.mode` 决定从哪个位点开始消费；`format` 指定消息格式（如 `json`、`csv`）。

### 3. DML：INSERT、VALUES 与 SELECT

| 语句 | 语法示例 | 说明 |
| --- | --- | --- |
| 写入目标表 | `INSERT INTO sink_table SELECT ... FROM source_table;` | 流模式下提交常驻作业，持续写入结果 |
| 覆盖写入 | `INSERT OVERWRITE sink_table SELECT ...;` | 仅批模式支持，先清空目标表再写入 |
| 内联查询 | `SELECT ... FROM (VALUES (1, 'a'), (2, 'b')) AS t(id, name);` | 不建表即可验证函数与语法 |
| 直接查询 | `SELECT ... FROM source_table;` | 结果输出到 SQL Client（或 TaskManager 日志），不会写入外部系统 |
| 多语句脚本 | 多条 SQL 以分号分隔 | 按顺序执行，可包含 `SET`、`CREATE`、`INSERT`、`SELECT` |

- 批模式下 `INSERT INTO` 处理完有界数据后作业结束，可在 Web UI 的 Completed Jobs 中看到；流模式下提交后持续运行，直到手动取消；
- `print` 连接器把每行结果写入 TaskManager 标准输出，格式为 `+I[...]`（追加）或 `-U[...]`、`+U[...]`（更新）、`-D[...]`（删除）。

### 4. 动态表、连续查询与流表二元性

这是 Flink SQL 最核心的心智模型：

- **动态表（Dynamic Table）**：与传统数据库里相对静态的表不同，动态表随时间不断变化。流中的每一条记录，都可以看作对动态表的一次插入（`+I`）、更新（`-U` / `+U`）或删除（`-D`）；
- **连续查询（Continuous Query）**：流模式下的 SQL 查询永不结束，每当输入动态表发生变化，查询就增量更新结果动态表；
- **流表二元性（Stream-Table Duality）**：流可以看作表的变化日志（Changelog），表也可以看作流在某一时刻的快照。因此“流 → 表 → SQL 连续查询 → 结果表 → 流”构成完整闭环。

```mermaid
flowchart LR
    Stream["输入流<br/>（追加或更新记录）"] -->|"追加 / 更新"| DynTable["输入动态表<br/>（随时间变化）"]
    DynTable -->|"连续查询<br/>（SQL）"| ResultTable["结果动态表"]
    ResultTable -->|"输出转换"| ResultStream["结果流<br/>（+I / -U / +U / -D）"]
    ResultStream -.->|"再次写入表"| Next["下游表 / Sink"]
```

举例：订单流按用户统计订单数。用户 alice 的第一笔订单到达时，动态表新增一行 `(alice, 1)`，输出 `+I[alice, 1]`；第二笔到达时，旧行被撤回、新行被写入，输出 `-U[alice, 1]` 与 `+U[alice, 2]`。如果下游只关心最终状态，可以使用 `tableau` 模式或带主键的 Upsert Sink；如果下游需要感知每次变化，则使用 `changelog` 模式或追加到 Kafka。

### 5. Changelog 与结果展示模式

Flink 用 `RowKind` 标记每一行变更的类型：

| RowKind | 符号 | 含义 | 典型来源 |
| --- | --- | --- | --- |
| `INSERT` | `+I` | 新增一行 | 追加流、首次聚合结果 |
| `UPDATE_BEFORE` | `-U` | 撤回更新前的旧行 | 聚合结果发生更新 |
| `UPDATE_AFTER` | `+U` | 写入更新后的新行 | 聚合结果发生更新 |
| `DELETE` | `-D` | 删除一行 | 删除流、Retract 流 |

SQL Client 支持三种结果展示模式，通过 `SET 'sql-client.execution.result-mode' = '...'` 切换：

| 模式 | 展示方式 | 适用场景 |
| --- | --- | --- |
| `tableau` | 物化结果并以表格形式原位刷新，显示当前结果快照 | 批模式查询、交互式查看最终结果（脚本中常用） |
| `changelog` | 不物化，逐条打印变更行及其 `RowKind` | 观察流式聚合的更新过程，理解 Changelog |
| `table` | 物化结果并以表格形式周期性刷新 | 需要以表格快照方式观察结果变化 |

> 流模式 `SELECT` 查询配合 `changelog` 模式最适合观察更新语义；`tableau` 模式在流模式下会不断物化结果，行数过多时受 `sql-client.execution.max-table-result.rows` 限制。

```mermaid
flowchart LR
    subgraph CL["Changelog 流（同一用户每次订单到达）"]
        I1["+I[alice, 1]"] --> U1["-U[alice, 1]"] --> U2["+U[alice, 2]"] --> U3["-U[alice, 2]"] --> U4["+U[alice, 3]"]
    end
    subgraph TB["结果动态表当前快照"]
        R1["alice | 1"] --> R2["alice | 2"] --> R3["alice | 3"]
    end
    CL -.->|"逐条应用变更，物化出当前表"| TB
```

### 6. 内置函数

Flink SQL 内置了大量标量函数与聚合函数，可直接用于 `SELECT`、`WHERE`、计算列与 `GROUP BY`：

| 类别 | 常用函数 | 示例 |
| --- | --- | --- |
| 字符串函数 | `UPPER`、`CONCAT`、`SUBSTRING`、`REGEXP_REPLACE`、`TRIM`、`CHAR_LENGTH` | `UPPER('flink')` → `FLINK` |
| 数学函数 | `ROUND`、`ABS`、`CEIL`、`FLOOR`、`MOD` | `ROUND(3.14159, 2)` → `3.14` |
| 条件函数 | `CASE WHEN`、`COALESCE`、`IF`、`NULLIF` | `COALESCE(NULL, 'default')` → `default` |
| 时间函数 | `CURRENT_TIMESTAMP`、`CURRENT_DATE`、`TIMESTAMPDIFF`、时间字面量 | `TIMESTAMPDIFF(MINUTE, TIMESTAMP '2026-01-01 10:00:00', TIMESTAMP '2026-01-01 10:25:30')` → `25` |
| 类型转换 | `CAST` | `CAST('123' AS INT) + 1` → `124` |
| 聚合函数 | `COUNT`、`SUM`、`AVG`、`MAX`、`MIN`、`COUNT(DISTINCT ...)` | `COUNT(CASE WHEN amount >= 500 THEN 1 END)` 条件聚合 |

完整清单见 [02-builtin-functions.sql](../sql-labs/05-sql-basics/02-builtin-functions.sql)；自定义 UDF / UDAF / UDTF 将在第 09 章介绍。

### 7. 流模式与批模式的差异

| 对比项 | 批模式（`batch`） | 流模式（`streaming`） |
| --- | --- | --- |
| 数据边界 | 只能处理有界数据，处理完作业结束 | 处理无界或有界数据，通常常驻运行 |
| 结果语义 | 只输出最终结果，全部为 `+I` | 持续输出更新，包含 `-U` / `+U` / `-D` |
| 时间属性 | 事件时间与处理时间均可用，Watermark 在批模式下有优化 | 事件时间依赖 Watermark 推进，处理时间依赖机器时钟 |
| 状态与 Checkpoint | 通常不需要长期状态 | 聚合、去重、Join 依赖状态与 Checkpoint |
| 优化方式 | 2.x 支持自适应批执行，可自动决定并行度与执行阶段 | 以流水线执行与增量计算为主 |
| 典型场景 | 离线报表、对账、批量回刷 | 实时大屏、实时风控、CDC 入湖、实时数仓 |

> 同一个 SQL 语句往往无需修改即可在两种模式间切换；脚本中显式 `SET 'execution.runtime-mode'` 是好习惯，可以避免依赖集群默认配置。

### 8. SQL 与 DataStream 对照

| 能力 | DataStream API | Flink SQL |
| --- | --- | --- |
| 数据源 | `env.fromData` / `env.fromSource` | `CREATE TABLE ... WITH ('connector' = ...)` |
| 映射 / 投影 | `map` | `SELECT` 表达式、计算列 |
| 过滤 | `filter` | `WHERE` |
| 一对多展开 | `flatMap` | `UNNEST` / `CROSS JOIN UNNEST` / UDTF |
| 按键分区 | `keyBy` | `GROUP BY` / 窗口 `PARTITION BY` |
| 聚合 | `reduce` / `aggregate` / `sum` | `GROUP BY` + `COUNT` / `SUM` / `AVG` 等 |
| 窗口 | `keyBy(...).window(...)` | 窗口 TVF（`TUMBLE` / `HOP` / `CUMULATE` / `SESSION`） |
| 分流 | Side Output | 多条 `INSERT ... SELECT ... WHERE ...` |
| 输出 | `print` / `sinkTo` | `INSERT INTO ... SELECT ...` |
| 类型系统 | `TypeInformation` / POJO | 表 Schema 与 SQL 数据类型 |
| 自定义逻辑 | RichFunction / ProcessFunction | UDF / UDAF / UDTF（第 09 章） |

## 二、原理深入

### 1. SQL 如何变成分布式作业

一条 SQL 提交后，Flink 依次经历解析（Parser）→ 校验（Validator，检查表、列、类型是否存在）→ 逻辑计划（Logical Plan）→ 优化（Optimizer，条件下推、列裁剪、聚合改写、算子复用等）→ 物理执行计划（Physical Plan）→ 转换为 DataStream 算子图并生成 JobGraph。可在 SQL Client 中用 `EXPLAIN SELECT ...;` 查看优化后的执行计划，第 12 章会结合调优分析。

### 2. 连续查询为什么需要状态

以 `SELECT user_id, COUNT(*) FROM orders GROUP BY user_id` 为例，查询必须记住每个用户当前的计数，否则无法在下一笔订单到达时输出正确的累计值，这些计数就是算子的状态（第 07 章）。状态规模随不同 key 的数量增长：key 基数越大状态越大，必要时加 TTL 或改用窗口聚合；窗口聚合把无界状态限定在有限区间内（第 06 章）；Checkpoint 定期持久化状态，故障后可恢复（第 08 章）。

### 3. 流表二元性的两种转换与批执行

- **追加流 ↔ 仅插入表**：每条记录都是新增，不修改历史行，如原始日志流；
- **Changelog 流 ↔ 可更新表**：流中带有 `+I`、`-U`、`+U`、`-D` 标记，可以还原出一张随时间更新的表；表上的更新也可以编码为 Changelog 流输出。

Flink 2.3 提供了 `FROM_CHANGELOG` 与 `TO_CHANGELOG`，用于在 SQL 中显式地在流与 Changelog 之间转换（第 09 章）。这解释了为什么流式 `GROUP BY` 的结果不能直接写入只接受追加的 Sink，而需要带主键的 Upsert Sink 或先做聚合/窗口处理。批模式下输入有界，Flink 2.x 的自适应批执行（Adaptive Batch Execution）会根据数据量在运行时动态决定部分算子的并行度与执行阶段；记住两点即可：批模式输出全部是 `+I` 且作业会结束，流模式输出可能是更新流且作业常驻。

## 三、动手实验

以下 SQL 实验均在 `docker/` 目录执行，请先启动环境：

```bash
cd docker
docker compose up -d --build
```

### 实验 1：SQL Client 与 VALUES 查询

**目的**：熟悉 SQL Client 非交互执行与 tableau 结果展示。

**运行命令**：

```bash
cd docker
docker compose exec -T jobmanager ./bin/sql-client.sh -f /opt/sql-labs/03-quickstart/02-hello-values.sql
```

**脚本路径**：[02-hello-values.sql](../sql-labs/03-quickstart/02-hello-values.sql)。

**预期结果**（tableau 表格，按 name 排序）：`Alice` 1 行、`Bob` 2 行、`Greg` 1 行，共 3 行。

也可复习第 03 章的 [01-hello-datagen.sql](../sql-labs/03-quickstart/01-hello-datagen.sql)：执行 `docker compose exec -T jobmanager ./bin/sql-client.sh -f /opt/sql-labs/03-quickstart/01-hello-datagen.sql`，再执行 `docker compose logs taskmanager | grep '+I\['`。批模式下 datagen 生成 5 条订单写入 `print` 连接器，日志出现 5 行 `+I[1, ...]` 到 `+I[5, ...]`，作业在 Web UI 的 Completed Jobs 中结束。

### 实验 2：DDL 计算列与 DML 写入 print

**目的**：掌握计算列、`CASE WHEN` 与 `INSERT INTO` 写入 `print` 连接器。

**运行命令**：

```bash
cd docker
docker compose exec -T jobmanager ./bin/sql-client.sh -f /opt/sql-labs/05-sql-basics/01-ddl-and-dml.sql
docker compose logs taskmanager | grep 'sink_print'
```

**脚本路径**：[01-ddl-and-dml.sql](../sql-labs/05-sql-basics/01-ddl-and-dml.sql)。

**预期结果**：批模式生成 5 条订单，`amount = price * quantity` 由计算列自动推导；`level` 按金额分档（`>= 1000` 为 `HIGH`，`>= 300` 为 `MEDIUM`，其余为 `LOW`）；TaskManager 日志出现 5 行类似 `sink_print> +I[1, <user_id>, <amount>, <level>]` 的输出，数值每次随机不同，作业结束后在 Completed Jobs 中可见。

### 实验 3：常用内置函数

**目的**：一次运行验证字符串、数学、条件、时间与类型转换函数。

**运行命令**：

```bash
cd docker
docker compose exec -T jobmanager ./bin/sql-client.sh -f /opt/sql-labs/05-sql-basics/02-builtin-functions.sql
```

**脚本路径**：[02-builtin-functions.sql](../sql-labs/05-sql-basics/02-builtin-functions.sql)。

**预期结果**（tableau 输出 1 行）：`upper_str=FLINK`、`concat_str=hello-flink`、`sub_str=flink`、`cleaned_phone=13812345678`、`rounded=3.14`、`abs_value=42`、`coalesce_val=default`、`if_val=yes`、`diff_minutes=25`、`cast_int=124`，`now_ts` 为当前时间戳。

### 实验 4：SQL 对照 filter 与聚合

**目的**：用 SQL 复现第 04 章的过滤与聚合算子。

**运行命令**：

```bash
cd docker
docker compose exec -T jobmanager ./bin/sql-client.sh -f /opt/sql-labs/04-datastream-basics/01-functions-and-filter.sql
docker compose exec -T jobmanager ./bin/sql-client.sh -f /opt/sql-labs/04-datastream-basics/02-aggregation.sql
```

**脚本路径**：[01-functions-and-filter.sql](../sql-labs/04-datastream-basics/01-functions-and-filter.sql)、[02-aggregation.sql](../sql-labs/04-datastream-basics/02-aggregation.sql)。

**预期结果**：第一个脚本的 `WHERE status = 'PAID' AND amount >= 100` 等价于 `filter`，因 `status` 为随机 4 位字符串通常输出 `Empty set`（0 行），可用 `VALUES` 构造确定数据验证；第二个脚本按随机 `category` 分组输出 `order_cnt`、`total_amount`、`avg_amount`、`max_amount`、`big_order_cnt`，按 `total_amount` 降序，每次结果不同。

### 实验 5：在 Java 中执行 Flink SQL（Table API 入口）

**目的**：了解 SQL 不只在 SQL Client 中运行，也可以在 Java 程序中通过 `TableEnvironment.executeSql(...)` 执行。

**运行命令**（本地 MiniCluster，无需 Docker）：

```bash
cd java-labs
mvn -q compile exec:exec -Dexec.mainClass=com.flinkdocs.ch05.TableApiBasicJob
```

**代码路径**：[TableApiBasicJob.java](../java-labs/src/main/java/com/flinkdocs/ch05/TableApiBasicJob.java)。

**预期结果**：程序以批模式创建 datagen 临时表 `orders`（10 行，`user_id` 为随机 4 位字符串），执行 `GROUP BY user_id`，通过 `TableResult.print()` 以 `+I[...]` 形式打印每个用户的 `order_cnt` 与 `total_amount`，每次运行结果不同。提交集群可先 `mvn -q clean package -DskipTests`，再在 `docker/` 目录执行 `docker compose exec jobmanager ./bin/flink run -c com.flinkdocs.ch05.TableApiBasicJob /opt/flink/java-labs/target/flink-labs-1.0.0.jar`。

**拓展预览（第 09 章）**：执行 `mvn -q compile exec:exec -Dexec.mainClass=com.flinkdocs.ch09.TableApiJoinJob` 运行 [TableApiJoinJob.java](../java-labs/src/main/java/com/flinkdocs/ch09/TableApiJoinJob.java)：内连接聚合输出 `Alice / Shanghai / 2 / 7038.0` 与 `Bob / Beijing / 1 / 59.0`（`user_id=4` 的订单因维表缺失被过滤）；左连接保留全部 4 笔订单，`user_id=4` 的用户名与城市为 `null`。

### 实验 6（练习）：实时订单统计（按分钟、按品类）

**目的**：综合运用 DDL、事件时间、窗口与聚合，完成阶段一验收目标。本练习不依赖仓库脚本，可在交互式 SQL Client 中执行或保存为自己的练习文件。

**思路**：用 `datagen` 持续生成含 `order_id`、`category`、`amount`、`order_time` 的订单并声明 Watermark；用窗口 TVF `TUMBLE(TABLE orders, DESCRIPTOR(order_time), INTERVAL '1' MINUTE)` 按 `window_start, window_end, category` 分组求订单数与总金额；写入 `print` 连接器后用 `docker compose logs -f taskmanager` 观察 `+I` 输出（若直接 `SELECT` 查询，可用 `changelog` 结果模式观察），观察完成后取消作业。

**参考 SQL 骨架**（窗口 TVF 细节见第 06 章）：

```sql
SET 'execution.runtime-mode' = 'streaming';
CREATE TABLE orders (
    order_id BIGINT, category STRING, amount DECIMAL(10, 2), order_time TIMESTAMP(3),
    WATERMARK FOR order_time AS order_time - INTERVAL '5' SECOND
) WITH (
    'connector' = 'datagen', 'rows-per-second' = '5',
    'fields.order_id.kind' = 'sequence', 'fields.order_id.start' = '1', 'fields.order_id.end' = '100000',
    'fields.category.length' = '3', 'fields.amount.min' = '10', 'fields.amount.max' = '1000',
    'fields.order_time.kind' = 'random', 'fields.order_time.max-past' = '30 s'
);
CREATE TABLE sink_print (
    window_start TIMESTAMP(3), window_end TIMESTAMP(3), category STRING,
    order_cnt BIGINT, total_amount DECIMAL(10, 2)
) WITH ('connector' = 'print');
INSERT INTO sink_print
SELECT window_start, window_end, category, COUNT(*) AS order_cnt, SUM(amount) AS total_amount
FROM TABLE(TUMBLE(TABLE orders, DESCRIPTOR(order_time), INTERVAL '1' MINUTE))
GROUP BY window_start, window_end, category;
```

**预期结果**：TaskManager 日志持续出现 `+I[<window_start>, <window_end>, <category>, <order_cnt>, <total_amount>]`，每行对应一分钟窗口内某个品类的统计结果。可把查询改成不带窗口的 `GROUP BY category`，对比观察累计统计输出的 `-U` / `+U` 更新；也可把 `print` 换成 Kafka Sink 或 Filesystem Sink，为第 10 章做准备。

## 四、最佳实践 / 进阶技巧

- **脚本显式声明模式，调试流作业用 `changelog`**：开头显式 `SET` 执行模式与结果模式；`changelog` 能直接看到 `+I` / `-U` / `+U` / `-D`，是理解更新语义与排查结果错误的最好工具，批模式与最终结果查看用 `tableau`。
- **用计算列消除重复表达式，事件时间要声明 Watermark**：把 `price * quantity`、`CASE WHEN ...` 放进计算列；`TIMESTAMP(3)` 列不会自动成为事件时间，必须用 `WATERMARK FOR` 声明，处理时间用 `PROCTIME()`。
- **主键用于优化而不是去重，控制状态规模**：`PRIMARY KEY (...) NOT ENFORCED` 只告诉优化器按主键更新，真正的去重需要 `ROW_NUMBER` 或状态 TTL（第 07 章）；持续 `GROUP BY` 状态随 key 基数增长，高基数场景优先窗口聚合。
- **Kafka 连接注意地址与消费组**：容器内写 `kafka:29092`；同一作业重复提交时使用不同的 `properties.group.id`，避免从旧位点继续消费。
- **用 `EXPLAIN` 看计划**：复杂查询先 `EXPLAIN` 观察算子链、聚合方式与状态算子，再决定是否调优。

## 五、常见坑与排查

| 现象 | 原因与处理 |
| --- | --- |
| 报错找不到 `kafka` 连接器 | 自定义镜像未构建完成或未加载连接器 Jar；在 `docker/` 执行 `docker compose up -d --build --force-recreate` 重新构建镜像 |
| Kafka 连接超时或 `Connection refused` | 容器内必须使用 `kafka:29092`；`localhost:9092` 只适用于宿主机工具；确认 Kafka 容器为 `healthy` |
| 流作业执行后 SQL Client 一直不返回 | `INSERT INTO` 在流模式下常驻运行是正常现象；可按 `Ctrl+C` 退出客户端，用 `./bin/flink list -r` 查看并用 `./bin/flink cancel <job-id>` 取消 |
| 日志中看不到 `print` 输出 | `print` 输出在 TaskManager 标准输出；批作业结束快，用 `docker compose logs taskmanager \| grep '+I['` 或按前缀过滤；确认作业确实已运行完成 |
| `tableau` 模式流查询行数不刷新或提示超过限制 | 流式聚合在 `tableau` 模式下持续物化；改用 `changelog` 模式，或调整 `sql-client.execution.max-table-result.rows` |
| 批模式报错不支持无界数据源 | `batch` 模式要求有界输入；datagen 去掉 `number-of-rows` 后是无界流，需改为 `streaming` 模式或补上有界参数 |
| 窗口不触发、结果迟迟不输出 | 没有声明事件时间 Watermark、Watermark 未推进（某分区无数据或乱序容忍度过小）；检查 `WATERMARK FOR` 与第 06 章内容 |
| `INSERT` 报列类型或列数不匹配 | 目标表与查询列数、类型需一致；必要时使用 `CAST` 或调整 `DECIMAL` 精度 |
| 多次运行脚本报表已存在 | 使用 `CREATE TEMPORARY TABLE` 或 `CREATE TABLE IF NOT EXISTS`，或在交互式客户端中先 `DROP TABLE` |

## 六、本章小结

- SQL Client 支持交互式与 `-f` 脚本两种运行方式，常用配置包括 `execution.runtime-mode`、`sql-client.execution.result-mode`、`execution.attached` 与 `pipeline.name`。
- DDL 用 `CREATE TABLE ... WITH (...)` 定义源表与目标表，支持计算列、`PRIMARY KEY ... NOT ENFORCED`、`WATERMARK FOR` 事件时间与 `PROCTIME()` 处理时间；DML 包括 `INSERT INTO`、批模式的 `INSERT OVERWRITE`、`VALUES` 与 `SELECT`，流模式写入会常驻运行。
- 流模式下的表是动态表，查询是连续查询，结果以 Changelog 输出；`+I`、`-U`、`+U`、`-D` 分别表示新增、撤回旧行、写入新行与删除；结果模式 `tableau`、`changelog`、`table` 分别适合最终结果查看、更新过程观察与表格快照刷新。
- 流模式与批模式在数据边界、结果语义、状态与优化上存在差异；SQL 与 DataStream 算子一一对应，但 SQL 开发效率更高。

## 七、自测题

1. **选择题**：在 Flink SQL 的 Changelog 中，更新一条已有记录时，旧行与新行的 `RowKind` 分别是什么？
   A. `+I` 与 `-D`　B. `-U` 与 `+U`　C. `+U` 与 `-U`　D. `-D` 与 `+I`
2. **选择题**：在 SQL Client 中观察流式 `GROUP BY` 查询的每次更新过程，最适合的结果模式是？
   A. `tableau`　B. `changelog`　C. `table`　D. `batch`
3. **简答题**：什么是流表二元性？请结合“订单流按用户统计订单数”说明输入流、动态表与输出 Changelog 之间的关系。
4. **简答题**：Flink SQL 的批模式与流模式有哪些主要差异？各举一个适用场景。
5. **操作题**：写出一段 DDL，定义 Kafka 源表 `kafka_orders`，包含 `order_id BIGINT`、`category STRING`、`amount DECIMAL(10, 2)`、`order_time TIMESTAMP(3)`，声明事件时间 Watermark 容忍 5 秒乱序，并从 `orders` 主题最早位点消费、按 JSON 解析。
6. **设计题**：写出“实时订单统计（按分钟、按品类）”的核心 SQL 思路：源表如何定义、使用什么窗口、如何分组与聚合、如何验证结果。说明如果去掉窗口、直接 `GROUP BY category`，输出会有什么不同。

<details>
<summary>参考答案</summary>

1. **B**。更新前旧行标记为 `-U`（UPDATE_BEFORE），更新后新行标记为 `+U`（UPDATE_AFTER）。
2. **B**。`changelog` 模式逐条打印变更行与 `RowKind`；`tableau` 与 `table` 会物化结果，不便于观察每次更新。
3. 流可以看作表的变化日志，表可以看作流在某一时刻的快照。订单流中的每条订单是对动态表的插入或更新；按用户统计的连续查询维护每个用户的计数状态，第一笔订单输出 `+I[user, 1]`，后续订单到达时输出 `-U[user, n]` 与 `+U[user, n+1]`，结果表的变化又编码成 Changelog 流输出给下游。
4. 批模式只处理有界数据，作业处理完即结束，结果全部为 `+I`，适合离线报表、对账与批量回刷；流模式可处理无界数据，作业常驻，聚合结果以 Changelog 更新，依赖状态与 Checkpoint，适合实时大屏、实时风控、CDC 入湖等。2.x 批模式还支持自适应批执行。
5. 参考：
```sql
CREATE TABLE kafka_orders (
    order_id BIGINT, category STRING, amount DECIMAL(10, 2), order_time TIMESTAMP(3),
    WATERMARK FOR order_time AS order_time - INTERVAL '5' SECOND
) WITH (
    'connector' = 'kafka', 'topic' = 'orders',
    'properties.bootstrap.servers' = 'kafka:29092', 'properties.group.id' = 'flink-sql-homework',
    'scan.startup.mode' = 'earliest-offset', 'format' = 'json'
);
```
> **提示**：Flink JSON Format 直接解析 `TIMESTAMP(3)` 字段时要求毫秒格式（如 `2026-12-19 10:00:01.000`）。如果 JSON 中的时间字符串不带毫秒，可把 `order_time` 声明为 `STRING`，再用计算列 `event_time AS TO_TIMESTAMP(order_time, 'yyyy-MM-dd HH:mm:ss')` 转换并在 `event_time` 上声明 Watermark（见 [第 18 章综合实战](../18-production-practice/README.md)）。

6. 源表使用 datagen 或 Kafka，包含 `order_time TIMESTAMP(3)` 并用 `WATERMARK FOR order_time AS order_time - INTERVAL '5' SECOND` 声明事件时间；查询使用窗口 TVF `TUMBLE(TABLE orders, DESCRIPTOR(order_time), INTERVAL '1' MINUTE)`，按 `window_start, window_end, category` 分组，计算 `COUNT(*)` 与 `SUM(amount)`，写入 `print` 连接器并用日志或 `changelog` 模式验证。去掉窗口直接 `GROUP BY category` 时，结果是每个品类的累计统计：首个订单输出 `+I`，之后每次订单到达都输出 `-U` 与 `+U` 更新；窗口统计则在每个窗口内独立累计，窗口触发后输出该窗口的结果。

</details>

## 八、官方参考

- Flink 2.3 文档 · SQL Client：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/table/sqlclient/>
- Flink 2.3 文档 · CREATE TABLE（DDL）：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/table/sql/create/>
- Flink 2.3 文档 · INSERT（DML）：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/table/sql/insert/>
- Flink 2.3 文档 · Dynamic Tables（动态表与流表二元性）：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/table/concepts/dynamic_tables/>
- Flink 2.3 文档 · 内置函数：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/table/functions/systemfunctions/>
- Flink 2.3 文档 · Kafka SQL Connector：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/connectors/table/kafka/>
