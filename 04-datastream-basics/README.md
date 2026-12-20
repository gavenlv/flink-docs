# 第 04 章 DataStream API 基础

> 所属阶段：阶段一 · 入门筑基 ｜ 难度：⭐⭐ ｜ 前置章节：[第 03 章 环境搭建与快速上手](../03-quickstart/README.md) ｜ 下一章：[第 05 章 Flink SQL 入门](../05-sql-basics/README.md)

## 学习目标

学完本章，你将能够：

- 掌握 `StreamExecutionEnvironment` 的创建、配置与 `execute()` 提交方式
- 使用 `env.fromData(...)` 与 `env.fromSource(Source, WatermarkStrategy, name)` 构建有界/无界数据源
- 熟练使用 `map` / `flatMap` / `filter` / `keyBy` / `reduce` / `aggregate` / `union` / `connect` 等算子
- 使用 `OutputTag` 与 `ProcessFunction` 实现 Side Output 分流，并正确获取侧输出流
- 使用 `print`、`FileSink` 与 `sinkTo(Sink)` 输出结果，理解 Sink V2 接口
- 理解 Flink 类型系统、`TypeInformation`、`.returns()` 与 POJO 规则，能排查类型推断问题
- 编写 RichFunction，掌握 `open(OpenContext)` / `close()` 生命周期与并行度设置层级

## 本章导读

第 03 章的 WordCount 已经让你跑通了第一个 DataStream 作业，但那时只是“照葫芦画瓢”。本章把 DataStream API 拆成四个部分系统讲解：**执行环境（Environment）→ 数据源（Source）→ 转换（Transformation）→ 输出（Sink）**，再补齐类型系统、UDF 与并行度这些写出可维护作业所必需的知识。

DataStream API 是 Flink 最底层的编程接口，Flink SQL 和 Table API 最终也会被编译成类似的算子图执行。掌握 DataStream，不仅能处理 SQL 难以表达的复杂逻辑（自定义状态、Side Output、细粒度控制），也能帮你看懂 Web UI 上的拓扑图与执行计划。

```mermaid
flowchart LR
    Env["StreamExecutionEnvironment<br/>执行环境"] --> Src["Source<br/>fromData / fromSource"]
    Src --> T1["Transformation<br/>map / flatMap / filter"]
    T1 --> T2["keyBy<br/>按 key 重分区"]
    T2 --> T3["reduce / aggregate<br/>有状态聚合"]
    T3 --> Sink["Sink<br/>print / FileSink / sinkTo"]
    Sink --> Exec["env.execute()<br/>触发提交"]
```

## 一、核心概念

### 1. 执行环境（StreamExecutionEnvironment）

```java
StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
env.setParallelism(1);
// ... 定义 Source、Transformation、Sink
env.execute("MyJob");
```

- `getExecutionEnvironment()` 会根据运行上下文返回合适的执行环境：在 IDE 中直接运行时创建本地 MiniCluster，通过 `flink run` 提交时连接远程集群；单元测试中常用 `StreamExecutionEnvironment.createLocalEnvironment(1)`（见 [DataStreamApiDemoJobTest.java](../java-labs/src/test/java/com/flinkdocs/ch04/DataStreamApiDemoJobTest.java)）；
- `env.execute(...)` 之前的所有算子调用只是**构建作业图**，调用 `execute` 才会真正提交并运行；有界数据可以用批执行模式（`RuntimeExecutionMode.BATCH`）运行，本章示例使用默认流执行模式；
- Flink 2.x 中 Checkpoint、状态后端、重启策略等通过 `Configuration` 或 `config.yaml` 配置，不再使用 `env.setStateBackend(...)` 与 `RestartStrategies`（第 08 章展开）。

### 2. Source：数据从哪里来

| 数据源 | API | 有界/无界 | 说明 |
| --- | --- | --- | --- |
| 内存集合 | `env.fromData(T... data)` | 有界 | Flink 2.x 推荐的写法，适合测试与演示；数据不可并行切分 |
| 新 Source API | `env.fromSource(source, watermarkStrategy, name)` | 由 Source 决定 | 统一接入 Kafka、文件、自定义 Source 等，Flink 2.x 唯一推荐方式 |
| 内置序列源 | `env.fromSource(new NumberSequenceSource(1L, 20L), ...)` | 有界 | 生成连续数字，适合学习新 Source API |

> **版本提示**：Flink 2.x 已将旧 `SourceFunction` 与 `env.addSource(...)` 标记为 legacy（位于 `org.apache.flink.streaming.api.functions.source.legacy` 包）并废弃，依赖旧接口的 `FlinkKafkaConsumer` 等旧连接器已移除；旧教程中的 `addSource(new FlinkKafkaConsumer<>(...))` 需要改为 `env.fromSource(new KafkaSource..., WatermarkStrategy..., "name")`，Kafka Source 的完整用法见第 10 章。

```java
DataStream<String> lines = env.fromData("hello flink", "hello world");
DataStream<Long> numbers = env.fromSource(
        new NumberSequenceSource(1L, 20L), WatermarkStrategy.noWatermarks(), "number-sequence");
```

### 3. Transformation：常用算子

| 算子 | 作用 | 输入输出 | 是否按键/有状态 | 典型用途 |
| --- | --- | --- | --- | --- |
| `map` | 一对一转换 | 1 条 → 1 条 | 否 | 格式转换、字段提取 |
| `flatMap` | 一对多转换 | 1 条 → 0~N 条 | 否 | 拆词、展开数组、过滤兼转换 |
| `filter` | 条件过滤 | 1 条 → 0 或 1 条 | 否 | 保留满足条件的记录 |
| `keyBy` | 按 key 重分区 | 返回 `KeyedStream` | 是（Hash 交换） | 聚合、窗口、键控状态的前置 |
| `reduce` | 两两合并 | 每条输入都可能输出一条更新 | 是（Keyed） | 求最大值、累计值 |
| `aggregate` | 增量聚合 | 每条输入更新累加器 | 是（Keyed/Window） | 计数、求和、求平均 |
| `sum` / `min` / `max` / `minBy` / `maxBy` | 内置聚合 | 每条输入输出更新 | 是（Keyed） | 简单累计统计 |
| `union` | 合并多条同类型流 | 多条流 → 一条流 | 否 | 多分区日志合并 |
| `connect` | 连接两条不同类型流 | 两条流 → `ConnectedStreams` | 可选 | 主流 + 规则/配置流 |
| `window` | 开窗 | 返回 `WindowedStream` | 是（Keyed） | 按时间/数量聚合（第 06 章） |
| `process` | 底层处理 | 可访问时间、定时器、侧输出 | 是（Keyed 时可访问状态） | 复杂逻辑、Side Output |

#### 3.1 基本转换：map / flatMap / filter

```java
DataStream<String> highValue = orders
        .filter(order -> order.amount >= 1000)
        .map(order -> order.user + " 消费 " + order.amount + " 元");

DataStream<String> tags = orders
        .flatMap((Order order, Collector<String> out) -> {
            out.collect("user:" + order.user);
            out.collect("category:" + order.category);
        })
        .returns(Types.STRING);
```

- 使用 Java Lambda 时，如果返回类型包含泛型（如 `Tuple2<String, Integer>`）或编译器无法推断，必须调用 `.returns(...)` 显式声明类型，否则运行时会报“无法推断返回类型”；
- 完整代码见 [DataStreamApiDemoJob.java](../java-labs/src/main/java/com/flinkdocs/ch04/DataStreamApiDemoJob.java)。

#### 3.2 keyBy 与有状态聚合

`keyBy` 按 key 的哈希值把数据分发到下游不同 Subtask，保证相同 key 的数据进入同一个 Subtask。之后可以接 `reduce`、`aggregate`、`sum` 等聚合算子，它们会为每个 key 维护状态：

- `keyBy` 接收 `KeySelector`（如 `order -> order.user`），返回 `KeyedStream`；
- `reduce` 是**增量**聚合：每来一条数据就与已有结果合并并输出一次更新，因此 5 条订单可能输出 5 条结果，而不是每个用户只输出 1 条；例如 `orders.keyBy(o -> o.user).reduce((a, b) -> a.amount >= b.amount ? a : b)` 保留每个用户金额最大的订单；
- `sum(1)` 这类内置聚合同样按键维护状态，第 03 章 WordCount 的 `keyBy(...).sum(1)` 即为此模式；
- `aggregate(AggregateFunction)` 适合自定义累加器（如同时算总和与计数），接口更清晰、状态更小，第 06 章窗口聚合会使用。

#### 3.3 union 与 connect

| 对比项 | `union` | `connect` |
| --- | --- | --- |
| 流的类型 | 必须相同 | 可以不同 |
| 返回结果 | 一条 `DataStream` | `ConnectedStreams`，需再接 `map` / `flatMap` / `process` |
| 状态 | 合并后按需再 `keyBy` | 可分别处理两条流，也可共享键控状态 |
| 典型场景 | 多路同构日志合并 | 业务流 + 规则/配置流、双流关联 |

典型写法：`appOrders.union(webOrders, miniProgramOrders)` 合并同类型流；`orders.connect(rules).flatMap(new CoFlatMapFunction<Order, Rule, String>() { ... })` 中，`flatMap1` 处理订单流、`flatMap2` 处理规则流。

#### 3.4 窗口入门

窗口把无界流切分成一段段有界数据再聚合，通常与 `keyBy` 搭配：

```java
DataStream<String> windowed = events
        .keyBy(event -> event.user)
        .window(TumblingEventTimeWindows.of(Duration.ofSeconds(10)))
        .aggregate(new RevenueAggregate(), new WindowResultFunction());
```

完整写法（含 `assignTimestampsAndWatermarks`）见 [EventTimeWindowJob.java](../java-labs/src/main/java/com/flinkdocs/ch06/EventTimeWindowJob.java)。事件时间、Watermark、各类窗口与迟到数据放在第 06 章，本章只需理解“窗口 = 按 key 分组 + 按时间切分 + 聚合”的编程结构。

#### 3.5 Side Output（侧输出流）

当一个算子需要把数据分成主输出与若干“特殊分支”时（如正常订单与欺诈订单），使用 Side Output：

```java
OutputTag<Order> fraudTag = new OutputTag<>("fraud-order", TypeInformation.of(Order.class));

SingleOutputStreamOperator<Order> normal = orders.process(new ProcessFunction<Order, Order>() {
    @Override
    public void processElement(Order value, Context ctx, Collector<Order> out) {
        if (value.amount > 5000) {
            ctx.output(fraudTag, value);   // 侧输出
        } else {
            out.collect(value);            // 主输出
        }
    }
});
DataStream<Order> fraud = normal.getSideOutput(fraudTag);
```

要点：`OutputTag` 在 Flink 2.x 中需传入名称与 `TypeInformation`；`ctx.output(tag, value)` 写出侧输出，`out.collect(value)` 写出主输出；`getSideOutput(tag)` 定义在 `SingleOutputStreamOperator` 上，必须从 `process` 返回的主流对象获取。完整示例见 [SideOutputJob.java](../java-labs/src/main/java/com/flinkdocs/ch04/SideOutputJob.java)。

```mermaid
flowchart LR
    Src["fromData 订单流"] --> Filter["filter + map<br/>大额订单格式化"]
    Src --> FM["flatMap<br/>拆分 user / category 标签"]
    Src --> KB["keyBy(user) + reduce<br/>每用户最大订单"]
    Src --> Proc["ProcessFunction"]
    Proc -->|"主输出"| Normal["normal 流"]
    Proc -->|"ctx.output(fraudTag)"| Fraud["fraud 侧输出流"]
```

### 4. Sink：结果写到哪里

| Sink | 写法 | 说明 |
| --- | --- | --- |
| print | `stream.print("prefix")` | 输出到标准输出（集群中在 TaskManager 日志），仅用于调试 |
| FileSink | `stream.sinkTo(FileSink...)` | Sink V2，写入本地/分布式文件系统，支持 Exactly-Once |
| 自定义 Sink | 实现 `Sink<T>` 与 `SinkWriter<T>`，`stream.sinkTo(sink)` | 自定义输出逻辑，第 10 章详解 |

> **版本提示**：Flink 2.x 已将旧 `SinkFunction` 与 `DataStream.addSink(...)` 标记为 legacy 并废弃，新作业的输出统一走 `sinkTo(Sink)`（Sink V2 接口）。

```java
FileSink<String> sink = FileSink
        .forRowFormat(new Path("file:///opt/flink/data/file-sink"), new SimpleStringEncoder<String>("UTF-8"))
        .withBucketAssigner(new DateTimeBucketAssigner<>("yyyy-MM-dd--HH"))
        .withOutputFileConfig(OutputFileConfig.builder().withPartPrefix("orders").withPartSuffix(".csv").build())
        .build();
lines.sinkTo(sink);
```

完整代码见 [FileSinkJob.java](../java-labs/src/main/java/com/flinkdocs/ch04/FileSinkJob.java)：作业开启了 5 秒 Checkpoint，按小时分桶，文件滚动策略为 10 秒或 1 MB。

### 5. 类型系统与 TypeInformation

Flink 需要知道每条数据如何序列化，才能在算子之间传输、写入状态与 Checkpoint。`TypeInformation<T>` 描述类型及其序列化器，常见来源：

| 类型 | 示例 | 说明 |
| --- | --- | --- |
| 基本类型及包装类型 | `Types.STRING`、`Types.INT`、`Types.LONG` | 序列化效率高 |
| 元组 | `Tuple2.of("hello", 1)`、`Types.TUPLE(Types.STRING, Types.INT)` | 快速组合少量字段，字段用 `f0` / `f1` 访问 |
| POJO | `Order` | 字段名明确、易扩展，推荐用于业务数据 |
| Row | `Row.of(...)` | 动态结构，Table API 常用 |
| 泛型/未知类型 | Kryo 序列化回退 | 性能较差、Schema 演进困难，应尽量避免 |

**POJO 规则**（满足以下条件的类会被 Flink 识别为 POJO，否则退化为 Kryo 通用序列化）：

- 类是 `public` 的独立类（不能是非静态内部类）；
- 有 `public` 无参构造函数；
- 所有非静态、非 `transient` 字段要么是 `public`，要么提供标准的 getter / setter；
- 字段类型也是 Flink 支持的类型。

本课程的 [Order.java](../java-labs/src/main/java/com/flinkdocs/ch04/Order.java) 即符合上述规则：`public` 类、`public` 无参构造、字段全部 `public`。**Lambda 类型擦除**：Java Lambda 编译后丢失泛型信息，Flink 无法推断 `flatMap` 的输出是 `String`、`map` 的输出是 `Tuple2<String, Integer>` 时，需要显式调用 `.returns(Types.STRING)`、`.returns(Types.TUPLE(Types.STRING, Types.INT))`，或传入实现类 / 匿名类。

### 6. UDF 与 RichFunction

所有算子都接收函数接口（`MapFunction`、`FlatMapFunction`、`FilterFunction`、`ProcessFunction` 等），可以用 Lambda、匿名类或自定义类实现。需要访问运行时上下文、管理资源或使用状态时，应继承对应的 Rich 版本（如 `RichMapFunction`、`RichFlatMapFunction`）：

| 方法 | 调用时机 | 常见用途 |
| --- | --- | --- |
| `open(OpenContext openContext)` | 每个 Subtask 启动时调用一次，处理数据之前 | 初始化连接、加载配置、注册状态/指标 |
| `map` / `flatMap` / `processElement` | 每条数据调用一次 | 业务处理逻辑 |
| `close()` | Subtask 结束前调用一次 | 关闭连接、刷新缓冲 |

```java
public static class OrderMetricFunction extends RichMapFunction<Order, String> {
    private transient Counter orderCounter;
    @Override
    public void open(OpenContext openContext) {
        orderCounter = getRuntimeContext().getMetricGroup().counter("orders");
    }
    @Override
    public String map(Order order) {
        orderCounter.inc();
        return order.user + ":" + order.amount;
    }
}
```

- Flink 2.x 的 `open` 方法签名是 `open(OpenContext)`（`org.apache.flink.api.common.functions.OpenContext`），不再是 1.x 的 `open(Configuration)`；
- `getRuntimeContext()` 可获取并行度、Subtask 编号、状态、指标组、累加器等；累加器（Accumulator，如 `LongCounter`）可在作业结束后从 `JobExecutionResult` 读取，生产环境更推荐 Metrics（第 13 章）；持有非序列化资源的字段应声明为 `transient` 并在 `open` 中初始化。

### 7. 并行度设置层级

| 层级 | 写法 | 优先级 | 说明 |
| --- | --- | --- | --- |
| 算子级 | `.map(...).setParallelism(2)` | 最高 | 只影响当前算子 |
| 环境级 | `env.setParallelism(4)` | 中 | 作业内未单独设置的算子生效 |
| 客户端级 | `flink run -p 4` | 低 | 提交时覆盖默认值 |
| 集群级 | `parallelism.default` | 最低 | 配置文件中的全局默认值 |

## 二、原理深入

### 1. 惰性构建、类型推断与全局优化

每次调用 `map`、`filter`、`keyBy` 都只是返回新的 `DataStream` 并构建有向无环图，直到 `env.execute()` 才优化（合并算子链）并提交执行，这让同一套代码能在本地 MiniCluster 与远程集群上无缝运行。构建图时 Flink 需要推断每个算子的输出类型：Lambda 泛型信息被擦除后可能只能推断出 `Object`，导致报错或退化为 Kryo 序列化；显式 `.returns(...)` 或使用 POJO 才能生成高效序列化器并支持状态 Schema 演进。

### 2. keyBy 与增量聚合的输出语义

`keyBy` 之后相同 key 的数据进入同一个 Subtask，聚合算子为该 key 维护状态。`reduce` 每来一条数据就与已有结果合并并立即输出，因此输出的是**更新流**：同一用户可能先输出较小金额订单，再输出更大金额订单。对照 Flink SQL 的 `GROUP BY`，这正是 changelog 中 `+I`、`-U`、`+U` 的来源（第 05 章）。需要每个 key 只输出一次最终结果时，应使用窗口或 `KeyedProcessFunction` 定时器（第 06、07 章）。

```mermaid
flowchart LR
    Src["订单流<br/>alice 1500 / bob 59 / alice 500"] --> KB["keyBy(user)<br/>hash(user) % 2"]
    KB -->|"alice"| T0["Subtask 0<br/>ValueState：alice 累计 = 1500"]
    KB -->|"bob"| T1["Subtask 1<br/>ValueState：bob 累计 = 59"]
    T0 -->|"第 1 笔 alice"| O1["输出 (alice, 1500)"]
    T0 -->|"第 2 笔 alice"| O2["输出 (alice, 2000)<br/>增量更新，不是最终值"]
    T1 --> O3["输出 (bob, 59)"]
```

### 3. Sink V2 与 FileSink 的提交机制

`sinkTo(Sink)` 接收 Sink V2 接口。FileSink 先把数据写入 `in-progress` 临时文件，只有 Checkpoint 完成时才提交为正式文件；未开启 Checkpoint 时文件可能长期停留在进行中状态。因此 [FileSinkJob.java](../java-labs/src/main/java/com/flinkdocs/ch04/FileSinkJob.java) 在开头调用了 `env.enableCheckpointing(5_000)`，有界数据处理结束时也会触发最终提交。

## 三、动手实验

SQL 脚本实验需要先启动 Docker 环境（`cd docker && docker compose up -d --build`）；Java 实验既可以在本地运行，也可以打包后提交到 Docker 集群。

### 实验 1：SQL 视角对照——filter 与聚合

**目的**：用 SQL 体会与 DataStream 算子等价的过滤、投影与聚合。

**脚本与命令**：

```bash
cd docker
docker compose exec -T jobmanager ./bin/sql-client.sh -f /opt/sql-labs/04-datastream-basics/01-functions-and-filter.sql
docker compose exec -T jobmanager ./bin/sql-client.sh -f /opt/sql-labs/04-datastream-basics/02-aggregation.sql
```

脚本路径：[01-functions-and-filter.sql](../sql-labs/04-datastream-basics/01-functions-and-filter.sql)、[02-aggregation.sql](../sql-labs/04-datastream-basics/02-aggregation.sql)。

**预期结果**：

- `01-functions-and-filter.sql`：批模式下用 `VALUES` 构造 5 条确定性订单，第一条查询用 `WHERE status = 'PAID' AND amount >= 100` 过滤，预期只保留 `order_id = 1` 与 `order_id = 4` 两行；第二条查询演示 `SELECT` 中的表达式（`amount * 0.9 AS discounted_amount`），等价于 `map` 新增计算列。
- `02-aggregation.sql`：对 20 条随机订单按 `category` 分组，输出 `order_cnt`、`total_amount`、`avg_amount`、`max_amount` 与 `big_order_cnt`，按 `total_amount` 降序排列；每次运行随机值不同。其中 `COUNT(CASE WHEN amount >= 500 THEN 1 END)` 等价于“先 `filter` 再计数”的条件聚合。

### 实验 2：DataStreamApiDemoJob——filter / map / flatMap / keyBy / reduce

**目的**：运行第一个综合算子示例，观察三类输出及增量聚合语义。

**运行命令**（在 `java-labs` 目录执行）：

```bash
cd java-labs
mvn -q compile exec:exec -Dexec.mainClass=com.flinkdocs.ch04.DataStreamApiDemoJob
```

**代码路径**：[DataStreamApiDemoJob.java](../java-labs/src/main/java/com/flinkdocs/ch04/DataStreamApiDemoJob.java)，输入为 5 条 `Order`（alice 6999、bob 59、alice 39、carol 8999、bob 5999）。

**预期输出**（三类前缀可能交错，同一前缀内顺序保持）：

```text
high-value> alice 消费 6999.0 元
high-value> carol 消费 8999.0 元
high-value> bob 消费 5999.0 元
tags> user:alice
tags> category:phone
...（5 条订单 × 2 = 10 条标签）
max-order> Order{id=1, user='alice', category='phone', amount=6999.0, ...}
...（5 条输入对应 5 条增量更新，bob 最终为 5999.0，carol 为 8999.0）
```

**单元测试**：执行 `mvn -q test -Dtest=DataStreamApiDemoJobTest`，测试断言 `high-value` 恰好 3 条、`max-order` 恰好 5 条且每个用户最后一条更新为最大金额订单（见 [DataStreamApiDemoJobTest.java](../java-labs/src/test/java/com/flinkdocs/ch04/DataStreamApiDemoJobTest.java)）。

### 实验 3：SideOutputJob——ProcessFunction 与侧输出分流

**目的**：掌握 `OutputTag`、`ProcessFunction` 与 `getSideOutput` 的用法。

**运行命令**：

```bash
cd java-labs
mvn -q compile exec:exec -Dexec.mainClass=com.flinkdocs.ch04.SideOutputJob
mvn -q test -Dtest=SideOutputJobTest
```

**代码路径**：[SideOutputJob.java](../java-labs/src/main/java/com/flinkdocs/ch04/SideOutputJob.java)。

**预期结果**：主输出 `normal>` 打印金额 ≤ 5000 的 2 条订单（bob 59.0、dave 39.0），侧输出 `fraud>` 打印金额 > 5000 的 2 条订单（alice 6999.0、carol 8999.0）；两路输出可能交错。

### 实验 4：FileSinkJob——Sink V2 写入文件系统

**目的**：使用 `FileSink` 把结果写入文件，观察分桶、滚动与 Checkpoint 提交。

**运行命令**（推荐在 Docker 集群运行，输出目录已挂载到宿主机）：

```bash
cd java-labs
mvn -q clean package -DskipTests
cd ../docker
docker compose exec jobmanager ./bin/flink run \
  -c com.flinkdocs.ch04.FileSinkJob /opt/flink/java-labs/target/flink-labs-1.0.0.jar
docker compose exec jobmanager ls -R /opt/flink/data/file-sink
```

**代码路径**：[FileSinkJob.java](../java-labs/src/main/java/com/flinkdocs/ch04/FileSinkJob.java)。

**预期结果**：作业为有界数据源（3 行订单字符串），结束后在 `/opt/flink/data/file-sink`（宿主机 `docker/data/file-sink`）下生成按小时分桶的目录（如 `2026-12-19--14`），内含 `orders-...-0.csv` 之类的正式文件，内容为 `order,1001,alice,6999.00`、`order,1002,bob,59.00`、`order,1003,alice,39.00` 三行；作业开启了 5 秒 Checkpoint，若只看到 `.part` 临时文件，等待几秒或作业结束后再查看。可在 Jar 路径后追加参数指定输出目录，例如 `file:///opt/flink/data/file-sink-demo`。

> 本地直接运行（`mvn -q compile exec:exec -Dexec.mainClass=com.flinkdocs.ch04.FileSinkJob`）时默认路径 `/opt/flink/data/file-sink` 在 Windows 上不可写，建议通过 Docker 运行，或在 WSL / Linux 中传入可写目录参数。

### 实验 5：新 Source / Sink API 预览（ch10 示例）

**目的**：提前体验 `fromSource` 与 Sink V2 自定义实现。这两个类属于第 10 章，这里只做 API 预览。

```bash
cd java-labs
mvn -q compile exec:exec -Dexec.mainClass=com.flinkdocs.ch10.NumberSequenceSourceJob
mvn -q compile exec:exec -Dexec.mainClass=com.flinkdocs.ch10.CustomSinkJob
```

**代码路径**：[NumberSequenceSourceJob.java](../java-labs/src/main/java/com/flinkdocs/ch10/NumberSequenceSourceJob.java)、[CustomSinkJob.java](../java-labs/src/main/java/com/flinkdocs/ch10/CustomSinkJob.java)。

**预期结果**：`NumberSequenceSourceJob` 并行度为 2，输出 `1 的平方是 1` 到 `20 的平方是 400` 共 20 条，两条 Subtask 的输出顺序可能交错；`CustomSinkJob` 通过自定义 `LoggingSink`（实现 `Sink<String>` 与 `SinkWriter<String>`）输出 `[LoggingSink] ORDER-1` 到 `ORDER-3`。

## 四、最佳实践 / 进阶技巧

- **优先使用 POJO，Lambda 显式声明类型**：业务数据定义成满足 POJO 规则的类，比 `Tuple` 可读性更好，也避免 Kryo 通用序列化；泛型返回值养成加 `.returns(...)` 的习惯。
- **给算子命名并固定 uid**：为关键算子添加 `.name("...")` 与 `.uid("...")`，Web UI、指标与 Savepoint 恢复都依赖稳定的标识。
- **按需选择增量聚合或窗口聚合**：`keyBy + reduce/aggregate` 每条输入都输出更新，适合下游能处理更新流的场景；每个窗口只输出一次时使用窗口。
- **RichFunction 管理生命周期**：外部连接、线程池等重资源在 `open` 中初始化、`close` 中释放，字段声明为 `transient`，避免序列化失败。
- **`print` 只用于调试，SQL 与 DataStream 互补**：生产输出使用 FileSink 等可靠 Sink 并开启 Checkpoint；过滤、投影、聚合、Join 优先用 SQL，需要 Side Output、自定义状态、定时器时使用 DataStream。

## 五、常见坑与排查

| 现象 | 原因与处理 |
| --- | --- |
| 编译报错找不到 `addSource` / `addSink` / `SourceFunction`（或提示 deprecated / legacy） | Flink 2.x 新 API 使用 `env.fromSource(Source, WatermarkStrategy, name)` 与 `sinkTo(Sink)`；旧 `SourceFunction` / `SinkFunction` 仅以 legacy 形式保留，不应在新作业中使用 |
| 运行时提示无法推断返回类型，或输出类型变成 `Object` | Lambda 泛型信息被擦除；在 `flatMap` / `map` 后加 `.returns(Types.STRING)`、`.returns(Types.TUPLE(...))` 或使用 POJO 类 |
| POJO 被当作 GenericType 用 Kryo 序列化 | 检查类是否为 `public` 独立类（内部类必须 `static`）、是否有 `public` 无参构造、字段是否 `public` 或有 getter/setter |
| `keyBy + reduce` 输出条数比输入 key 多很多 | 这是增量聚合的正常语义：每条输入都会产生一次更新；需要最终结果请使用窗口或定时器 |
| `OutputTag` 编译报错或 `getSideOutput` 取不到数据 | Flink 2.x 构造 `OutputTag` 需传入 `TypeInformation`；`getSideOutput` 必须从 `process` 返回的 `SingleOutputStreamOperator` 上调用，并确认名称与类型一致 |
| FileSink 只看到 `.part` 临时文件、没有正式文件 | 作业未开启 Checkpoint 或 Checkpoint 尚未完成；开启 `env.enableCheckpointing(...)` 并等待提交完成 |
| 本地运行 FileSinkJob 报路径无权限或目录不存在 | 默认路径 `/opt/flink/data/file-sink` 是容器路径；本地运行请传入可写目录参数，或直接提交到 Docker 集群 |
| 运行时报 `ClassNotFoundException`（Table API 场景常见） | 使用了 `mvn exec:java`；改用 `mvn -q compile exec:exec -Dexec.mainClass=...`，原因见 [java-labs/README.md](../java-labs/README.md) |

## 六、本章小结

- DataStream 程序由执行环境、Source、Transformation、Sink 与 `env.execute()` 组成；算子在 `execute()` 之前只构建作业图。Flink 2.x 使用 `env.fromData(...)` 构造内存数据源（`fromElements(...)` 仍可用但不推荐），使用 `env.fromSource(Source, WatermarkStrategy, name)` 接入新 Source API；旧 `SourceFunction` / `addSource` / `addSink` 已废弃并移入 legacy 包。
- 常用算子：`map` / `flatMap` / `filter` 做无状态转换，`keyBy` 触发 Hash 分区并得到 `KeyedStream`，`reduce` / `aggregate` 做增量聚合，`union` 合并同类型流，`connect` 连接不同类型流。
- Side Output 通过 `OutputTag<T>("name", TypeInformation.of(T.class))` 定义，在 `ProcessFunction` 中用 `ctx.output` 写出，在 `SingleOutputStreamOperator` 上用 `getSideOutput` 获取。
- Flink 依赖 `TypeInformation` 做序列化，Lambda 需 `.returns(...)` 显式声明类型，业务数据优先设计为 POJO；RichFunction 的 `open(OpenContext)` 与 `close()` 在每个 Subtask 启动与结束时调用，并行度优先级为算子级 > 环境级 > 客户端级 > 集群级。

## 七、自测题

1. **选择题**：在 Flink 2.x 中，构造内存有界数据源推荐使用哪个 API？
   A. `env.addSource(new FromElementsFunction(...))`　B. `env.fromData(...)`　C. `env.fromElements(...)` 已被彻底删除且无替代　D. `env.readTextFile(...)`
2. **选择题**：下列哪个算子会触发按 key 的 Hash 数据交换？
   A. `map`　B. `filter`　C. `keyBy`　D. `union`
3. **简答题**：`union` 与 `connect` 有什么区别？各举一个适用场景。
4. **简答题**：满足哪些条件的类会被 Flink 识别为 POJO？为什么推荐业务数据使用 POJO 而不是 `Tuple` 或通用类型？
5. **操作题**：使用 `OutputTag`、`ProcessFunction` 与 `getSideOutput` 描述如何把订单流拆分为“正常订单”和“大额订单”两条流，写出关键代码片段。
6. **简答题**：需要实现“按用户统计 PV（每个用户的事件数）”，请写出核心算子链；如果还要统计 UV（去重用户数），在简化场景下可以如何组合算子？

<details>
<summary>参考答案</summary>

1. **B**。Flink 2.x 推荐 `env.fromData(...)`；`fromElements(...)` 仍可用但不推荐，`addSource` 依赖已废弃的 legacy `SourceFunction`。
2. **C**。`keyBy` 按 key 哈希取模分发到下游 Subtask；`map`、`filter` 为 Forward，`union` 只是合并多条流。
3. `union` 要求多条流类型相同，合并为一条 `DataStream`，适合多路同构日志合并；`connect` 允许两条流类型不同，返回 `ConnectedStreams`，需要再接 `map` / `flatMap` / `process` 分别处理，适合业务流与规则流/配置流关联。
4. 条件：`public` 独立类（内部类需 `static`）、`public` 无参构造、非静态非 `transient` 字段为 `public` 或有 getter/setter、字段类型受支持。POJO 字段名明确、可读性好，Flink 能生成高效序列化器并支持状态 Schema 演进，而 `Tuple` 字段无业务含义，泛型类型会退化为 Kryo 序列化。
5. 参考：`OutputTag<Order> bigTag = new OutputTag<>("big-order", TypeInformation.of(Order.class));` 在 `ProcessFunction.processElement` 中，金额大于 5000 时调用 `ctx.output(bigTag, value)`，否则 `out.collect(value)`；对返回的 `SingleOutputStreamOperator<Order> normal` 调用 `normal.getSideOutput(bigTag)` 即得大额订单侧输出流。
6. PV：`events.keyBy(e -> e.user).map(e -> Tuple2.of(e.user, 1L)).returns(Types.TUPLE(Types.STRING, Types.LONG)).keyBy(t -> t.f0).sum(1)`。UV 简化：先 `keyBy(user)` 去重（如 `reduce((a, b) -> a)` 每个用户只保留一条，或用键控状态记录“是否出现过”），再 `map` 为常量 `1` 并全局 `sum`。

</details>

## 八、官方参考

- Flink 2.3 文档 · DataStream API 概览：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/datastream/overview/>
- Flink 2.3 文档 · DataStream 算子：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/datastream/operators/overview/>
- Flink 2.3 文档 · 数据类型与序列化：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/datastream/fault-tolerance/serialization/types_serialization/>
- Flink 2.3 文档 · Side Output：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/datastream/side_output/>
- Flink 2.3 文档 · File Sink：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/connectors/datastream/file_sink/>
