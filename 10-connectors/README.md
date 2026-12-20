# 第 10 章 连接器与数据集成

> 所属阶段：阶段二 · 核心能力 ｜ 难度：⭐⭐ ｜ 前置章节：[第 05 章 Flink SQL 入门](../05-sql-basics/README.md)、[第 08 章 Checkpoint、Savepoint 与 Exactly-Once](../08-checkpoint/README.md)

## 学习目标

学完本章，你将能够：

- 熟练编写 Kafka SQL 源表与目标表 DDL，并解释核心选项的作用
- 使用 `KafkaSource` / `KafkaSink` 构建 Java 端到端管道，并正确开启 Exactly-Once
- 掌握 DataGen、Print、Filesystem、Blackhole 连接器与 JSON / CSV / Avro 等 Format 的定位与用法
- 说明 Flink CDC 与 Paimon / Iceberg 数据湖集成的基本架构与接入方式
- 使用新 Source API（FLIP-27）与 Sink V2 接口实现自定义数据源与自定义输出
- 独立搭建“Kafka 生产 → Flink SQL 清洗 → Kafka 输出”的端到端管道
- 排查连接器缺失、事务超时、偏移量、格式解析等常见问题

## 本章导读

Flink 作业很少“自给自足”：数据来自 Kafka、MySQL、文件或消息队列，结果又要写回 Kafka、数据库、数据湖或对象存储。连接器（Connector）是 Flink 与外部系统之间的桥梁，Format 则决定字节流如何解析为表结构中的行。

本章先跑通 Kafka 与 Filesystem 两条最常用的链路，再扩展到其他内置连接器、CDC 与数据湖，最后掌握自定义 Source / Sink 的扩展方式。所有实验基于本地 Docker 环境（Flink 2.3.1 + Kafka 4.1.0）。

```mermaid
flowchart LR
    subgraph Sources["数据源 Source"]
        KafkaIn["Kafka<br/>orders-input"]
        Gen["DataGen / CDC /<br/>NumberSequenceSource"]
    end
    subgraph Flink["Flink 作业：转换与状态"]
        SQL["Flink SQL<br/>过滤 / 计算列 / 聚合"]
        DS["DataStream<br/>map / keyBy / process"]
    end
    subgraph Sinks["数据目标 Sink"]
        KafkaOut["Kafka<br/>orders-output"]
        FS["Filesystem<br/>JSON 文件"]
        Print["Print<br/>TaskManager 日志"]
        Lake["数据湖 / 自定义 Sink<br/>Paimon / Iceberg"]
    end
    KafkaIn --> SQL
    Gen --> SQL
    Gen --> DS
    SQL --> KafkaOut
    SQL --> FS
    SQL --> Lake
    DS --> KafkaOut
    DS --> Print
```

## 核心概念

### 1. 连接器的两种入口

| 维度 | SQL / Table API | DataStream API |
| --- | --- | --- |
| 定义方式 | `CREATE TABLE ... WITH ('connector' = '...')` | `KafkaSource.builder()`、`KafkaSink.builder()` 等 |
| 依赖形式 | `flink-sql-connector-*`（含 Format 与客户端依赖） | `flink-connector-*` 及对应 Format 依赖 |
| 本课程版本 | `flink-sql-connector-kafka-5.1.0-2.3.jar` | `org.apache.flink:flink-connector-kafka:5.1.0-2.3` |
| 适用场景 | 声明式 ETL、实时数仓、快速集成 | 复杂事件处理、精细控制序列化与水位线 |

### 2. Kafka 连接器（SQL）

以下源表与目标表来自实验脚本 [02-kafka-pipeline.sql](../sql-labs/10-connectors/02-kafka-pipeline.sql)：

```sql
CREATE TABLE kafka_source (
    order_id BIGINT,
    user_id  STRING,
    amount   DECIMAL(10, 2),
    status   STRING
) WITH (
    'connector' = 'kafka',
    'topic' = 'orders-input',
    'properties.bootstrap.servers' = 'kafka:29092',
    'properties.group.id' = 'flink-labs-sql-kafka-source',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'json'
);

CREATE TABLE kafka_sink (
    order_id BIGINT,
    user_id  STRING,
    amount   DECIMAL(10, 2),
    level    STRING
) WITH (
    'connector' = 'kafka',
    'topic' = 'orders-output',
    'properties.bootstrap.servers' = 'kafka:29092',
    'format' = 'json',
    'sink.delivery-guarantee' = 'exactly-once',
    'sink.transactional-id-prefix' = 'flink-labs-sql-kafka-',
    'properties.transaction.timeout.ms' = '900000'
);
```

核心选项：

| 选项 | 适用 | 说明 |
| --- | --- | --- |
| `'connector'` | Source / Sink | 固定为 `'kafka'` |
| `'topic'` | Source / Sink | 主题名；Source 也可用 `'topic-pattern'` 订阅正则匹配的多个主题 |
| `'properties.bootstrap.servers'` | Source / Sink | 容器内为 `kafka:29092`，宿主机为 `localhost:9092` |
| `'properties.group.id'` | Source | 消费者组，决定 `group-offsets` 模式下的续消费位点；不同作业应使用不同组 |
| `'scan.startup.mode'` | Source | 起始消费位点：`earliest-offset`（最早）/ `latest-offset`（最新）/ `group-offsets`（组已提交位点）/ `specific-offsets` / `timestamp` |
| `'format'` | Source / Sink | 序列化格式，如 `'json'`、`'csv'` |
| `'sink.delivery-guarantee'` | Sink | `none` / `at-least-once` / `exactly-once`，默认 `at-least-once` |
| `'sink.transactional-id-prefix'` | Sink | 两阶段提交事务 ID 前缀，Exactly-Once 时必须显式设置且作业间唯一 |
| `'properties.transaction.timeout.ms'` | Sink | 生产者事务超时，不能超过 Broker 的 `transaction.max.timeout.ms`（默认 `900000`） |

### 3. Kafka 连接器（DataStream）

Java 侧使用 `KafkaSource` 与 `KafkaSink`，实验代码见 [KafkaPipelineJob.java](../java-labs/src/main/java/com/flinkdocs/ch10/KafkaPipelineJob.java)：

```java
KafkaSource<String> source = KafkaSource.<String>builder()
        .setBootstrapServers(bootstrapServers)
        .setTopics(inputTopic)
        .setGroupId("flink-labs-kafka-pipeline")
        .setStartingOffsets(OffsetsInitializer.earliest())
        .setValueOnlyDeserializer(new SimpleStringSchema())
        .build();

DataStream<String> input = env.fromSource(
        source, WatermarkStrategy.noWatermarks(), "kafka-source");

KafkaSink<String> sink = KafkaSink.<String>builder()
        .setBootstrapServers(bootstrapServers)
        .setRecordSerializer(KafkaRecordSerializationSchema.builder()
                .setTopic(outputTopic)
                .setValueSerializationSchema(new SimpleStringSchema())
                .build())
        .setDeliveryGuarantee(DeliveryGuarantee.EXACTLY_ONCE)
        .setTransactionalIdPrefix("flink-labs-kafka-pipeline-")
        .setProperty("transaction.timeout.ms", "900000")
        .build();

input.map(String::toUpperCase).sinkTo(sink);
```

要点：`env.fromSource(source, WatermarkStrategy, name)` 是 Flink 2.x 唯一的数据源接入方式；`KafkaSink` 的 `EXACTLY_ONCE` 依赖 Checkpoint，代码中通过 `env.enableCheckpointing(5_000, CheckpointingMode.EXACTLY_ONCE)` 开启，否则作业启动会报错；事务前缀必须作业间唯一。

### 4. 其他内置连接器与 Format

| 连接器 / Format | 标识 | 典型用途与关键选项 |
| --- | --- | --- |
| DataGen | `'connector'='datagen'` | 生成测试数据；`number-of-rows`、`rows-per-second`、`fields.<f>.kind/min/max/length/max-past/start/end` |
| Print | `'connector'='print'` | 调试输出到 TaskManager 标准输出，前缀 `+I`（追加）或 `+U/-U/+D`（更新/撤回） |
| Filesystem | `'connector'='filesystem'` | 写文件系统/对象存储；`path`、`format`、`sink.rolling-policy.file-size`、`sink.rolling-policy.rollover-interval` |
| Blackhole | `'connector'='blackhole'` | 丢弃所有数据，用于压测或占位调试 |
| JSON / CSV | `'format'='json'` / `'csv'` | 最常用的结构化文本格式，按字段名或列顺序映射 |
| Avro | `'format'='avro'` | Schema 驱动格式，需要额外引入 Avro Format 依赖，**默认镜像未包含**，本课程不安排可运行的 Avro 实验 |

DataGen 字段选项：`kind` 取 `random`（默认）或 `sequence`；`min` / `max` 为数值范围；`length` 为字符串长度；`max-past` 为时间字段相对当前时间的最大过去偏移（如 `'30 s'`）；`start` / `end` 为 `sequence` 的起止值。

Filesystem 写入路径在本课程环境中为 `file:///opt/flink/data/...`，对应宿主机 `docker/data/...`；批模式在作业结束（或文件滚动）时提交文件，流模式依赖 Checkpoint 提交。

### 5. Flink CDC 与数据湖集成（概念）

**Flink CDC（3.x）** 把数据库变更日志（MySQL Binlog、PostgreSQL WAL 等）接入 Flink，支持两种形态：在 SQL / Java 作业中把 CDC Source 当作普通表源使用；或用 YAML 描述 `source → transform → sink` 的 CDC Pipeline，由 Flink CDC CLI 提交。

```mermaid
flowchart LR
    MySQL["MySQL<br/>Binlog"] --> CDC["Flink CDC Source<br/>增量快照 + Binlog"]
    CDC --> Flink["Flink 作业<br/>清洗 / 关联 / 聚合"]
    Flink --> Kafka["Kafka<br/>变更消息"]
    Flink --> Paimon["Paimon<br/>湖仓表"]
    Flink --> Iceberg["Iceberg<br/>数据湖表"]
    Flink --> OLAP["Doris / StarRocks<br/>OLAP"]
```

**数据湖集成（Paimon / Iceberg）** 的思路是：把数据湖表注册为 Source / Sink，借助 Flink Checkpoint 与两阶段提交把流式写入与湖格式的提交协议对齐，实现流式入湖与批流统一。接入前需按官方文档下载与 Flink 2.3 兼容的 connector jar 放入 `/opt/flink/lib`（或作为 Maven 依赖），并配置 `connector`、`warehouse`、`catalog` 等选项或通过 `CREATE CATALOG` 注册 Catalog。

> 默认镜像未预置 CDC 与 Paimon / Iceberg 依赖，本章只介绍架构与接入步骤，不提供可运行脚本；请以官方文档的版本兼容矩阵为准。

### 6. 自定义 Source / Sink V2

Flink 2.x 已将 `SourceFunction`、`SinkFunction` 标记为 legacy 并废弃，Sink V1 已移除，自定义扩展基于新接口：

- **Source（FLIP-27）**：实现 `Source`（包含 `SplitEnumerator` 与 `SourceReader`），通过 `env.fromSource(source, watermarkStrategy, name)` 接入。学习阶段可直接使用内置 `NumberSequenceSource`（`org.apache.flink.api.connector.source.lib.NumberSequenceSource`），它按范围切分并生成数字序列，是理解 FLIP-27 分片并行读取的最小示例。
- **Sink V2**：实现 `Sink<T>` 的 `createWriter(WriterInitContext context)` 返回 `SinkWriter<T>`；在 `write(T element, Context context)` 中写出数据，在 `flush(boolean endOfInput)` 中处理缓冲与提交，在 `close()` 中释放资源；通过 `stream.sinkTo(sink)` 接入。`context.metricGroup()` 提供 `getNumRecordsSendCounter()` 等指标。完整示例见 [CustomSinkJob.java](../java-labs/src/main/java/com/flinkdocs/ch10/CustomSinkJob.java)。

```java
public static class LoggingSink implements Sink<String> {
    @Override
    public SinkWriter<String> createWriter(WriterInitContext context) {
        return new SinkWriter<String>() {
            private final Counter recordsOut =
                    context.metricGroup().getNumRecordsSendCounter();
            @Override
            public void write(String element, Context ctx) {
                recordsOut.inc();
                System.out.println("[LoggingSink] " + element);
            }
            @Override
            public void flush(boolean endOfInput) { }
            @Override
            public void close() { }
        };
    }
}
```

## 原理深入

### 1. Kafka Source 的偏移量与并行读取

- **并行度与分区**：一个 Source 子任务可消费一个或多个 Kafka 分区，并行度不宜超过主题分区数；主题 `orders-input` 有 3 个分区，并行度最多 3 才能吃满；Source 还会定期发现新增分区并重新分配。
- **起始位点**：`OffsetsInitializer.earliest()` / `latest()` / `committedOffsets()` 等决定每个分区的起始偏移量，SQL 中对应 `scan.startup.mode`。
- **偏移量提交**：开启 Checkpoint 后，消费位点随 Checkpoint 持久化，故障恢复从最近一次成功 Checkpoint 的位点继续消费，实现 Source 端 Exactly-Once；一致性不依赖 Kafka 消费者组提交位点。

```mermaid
flowchart LR
    subgraph TP["Kafka Topic：orders-input（3 分区）"]
        P0["Partition 0<br/>offset 0, 1, 2, ..."]
        P1["Partition 1<br/>offset 0, 1, 2, ..."]
        P2["Partition 2<br/>offset 0, 1, 2, ..."]
    end
    subgraph SRC["Kafka Source（并行度 = 3）"]
        S0["Source Subtask 0<br/>记录 offset"]
        S1["Source Subtask 1<br/>记录 offset"]
        S2["Source Subtask 2<br/>记录 offset"]
    end
    P0 --> S0
    P1 --> S1
    P2 --> S2
    S0 --> CP["Checkpoint<br/>保存各分区 offset"]
    S1 --> CP
    S2 --> CP
    CP -.->|"故障恢复从上次位点继续消费"| SRC
```

### 2. Kafka Sink 的 Exactly-Once 两阶段提交

```mermaid
sequenceDiagram
    participant JM as JobManager
    participant Sink as KafkaSink Subtask
    participant Kafka as Kafka Broker
    JM->>Sink: 触发 Checkpoint（注入 Barrier）
    Sink->>Kafka: 刷出缓冲记录，开始新事务
    Sink->>JM: 状态快照完成（记录待提交事务）
    JM->>Sink: 通知 Checkpoint 完成
    Sink->>Kafka: 提交事务 commitTransaction
    Note over Kafka: 消费者开启 read_committed 后只能读到已提交数据
    Note over Sink,Kafka: 失败恢复时未完成事务被中止，保证不重复不丢失
```

![端到端 Exactly-Once：Checkpoint + Kafka 两阶段提交（动图）](../assets/animations/exactly-once.gif)

> **动图演示**：事务缓冲区中的数据在 Checkpoint 完成前对下游不可见；Checkpoint 完成后 Sink 才提交事务，下游消费者看到已提交的消息（`+I 可见`）。与第 08 章共用同一张动图。

关键点：

1. **必须开启 Checkpoint**：没有 Checkpoint 就无法得知何时提交事务，`EXACTLY_ONCE` 模式下作业启动会报错；
2. **输出延迟**：数据在 Checkpoint 完成后才对下游可见，可见性延迟约为一个 Checkpoint 间隔（实验为 5 秒）；
3. **事务超时对齐**：Kafka 生产者默认 `transaction.timeout.ms` 为 3600000（1 小时），Broker 默认 `transaction.max.timeout.ms` 为 900000（15 分钟）；生产者超时大于 Broker 上限会导致初始化事务（InitProducerId）失败。因此 SQL 显式设置 `'properties.transaction.timeout.ms' = '900000'`，Java 设置 `.setProperty("transaction.timeout.ms", "900000")`；
4. **事务前缀唯一**：恢复作业时保持前缀不变，以便提交或中止遗留事务；不同作业使用相同前缀会互相干扰；
5. **下游消费语义**：下游消费者需开启 `isolation.level=read_committed` 才能只看到已提交事务的数据。

### 3. Filesystem Sink 的滚动与提交

Filesystem 连接器按 `sink.rolling-policy.*` 滚动生成分片文件；批模式在作业结束或文件滚动时提交，流模式在 Checkpoint 完成时提交，未提交文件对下游不可见。实验脚本 [01-filesystem-sink.sql](../sql-labs/10-connectors/01-filesystem-sink.sql) 使用批模式，datagen 生成 10 行后作业结束，因此在 `docker/data/sql-filesystem/` 下可以直接看到最终 JSON 文件。

## 动手实验

以下命令默认在仓库 `docker/` 目录执行（Java 本地运行在 `java-labs/` 目录执行）。若尚未启动环境，先执行 `docker compose up -d --build`。

### 实验 1：SQL 写入 Filesystem（JSON）

**目的**：用 DataGen 生成订单数据，经 Flink SQL 写入 Filesystem，观察 JSON 输出文件。

```bash
cd docker
docker compose exec -T jobmanager ./bin/sql-client.sh -f /opt/sql-labs/10-connectors/01-filesystem-sink.sql
```

脚本：[01-filesystem-sink.sql](../sql-labs/10-connectors/01-filesystem-sink.sql)。批模式下 DataGen 生成 10 条订单（`order_id` 为 1~10 的序列，`user_id` 为长度 4 的随机字符串，`amount` 在 10~500 之间），写入 `file:///opt/flink/data/sql-filesystem`，格式为 JSON。

预期结果：SQL Client 输出 `Execute statement succeeded`，作业很快结束并在 Web UI 的 Completed Jobs 中可见；宿主机 `docker/data/sql-filesystem/` 下生成 JSON 文件，内容类似（`user_id` 与 `amount` 随机，每次不同）：

```json
{"order_id":1,"user_id":"aB3x","amount":245.67}
{"order_id":2,"user_id":"K9mQ","amount":88.10}
```

### 实验 2：Kafka → Flink SQL 清洗 → Kafka（Exactly-Once）

**目的**：读取 `orders-input` 的 JSON 订单，只保留 `status = 'PAID'` 的记录，按金额打标 `HIGH` / `NORMAL`，以 Exactly-Once 写入 `orders-output`。

**步骤 1：创建主题**

```bash
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:29092 \
  --create --if-not-exists --topic orders-input --partitions 3 --replication-factor 1
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:29092 \
  --create --if-not-exists --topic orders-output --partitions 3 --replication-factor 1
```

**步骤 2：提交 SQL 作业**

```bash
docker compose exec -T jobmanager ./bin/sql-client.sh -f /opt/sql-labs/10-connectors/02-kafka-pipeline.sql
```

脚本：[02-kafka-pipeline.sql](../sql-labs/10-connectors/02-kafka-pipeline.sql)。脚本开启流模式、5 秒 Checkpoint 与 Exactly-Once，执行后返回 Job ID，作业在后台持续运行。

**步骤 3：向 `orders-input` 生产 JSON 消息**

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:29092 --topic orders-input
```

逐行输入并回车（完成后按 `Ctrl+C` 退出）：

```json
{"order_id":1,"user_id":"alice","amount":1500.00,"status":"PAID"}
{"order_id":2,"user_id":"bob","amount":300.00,"status":"CREATED"}
{"order_id":3,"user_id":"carol","amount":800.00,"status":"PAID"}
```

**步骤 4：消费 `orders-output` 观察结果**

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:29092 --topic orders-output --from-beginning
```

预期输出（最多等待一个 Checkpoint 周期，约 5 秒）：

```json
{"order_id":1,"user_id":"alice","amount":1500.00,"level":"HIGH"}
{"order_id":3,"user_id":"carol","amount":800.00,"level":"NORMAL"}
```

`order_id=2` 因 `status` 不是 `PAID` 被过滤；数据延迟约一个 Checkpoint 周期才出现，正是两阶段提交的体现。验证完成后查看并取消作业：

```bash
docker compose exec jobmanager ./bin/flink list -r
docker compose exec jobmanager ./bin/flink cancel <job-id>
```

### 实验 3：Java 端到端 Kafka 管道

**目的**：用 DataStream API 实现 `KafkaSource → map(转大写) → KafkaSink`，开启 Exactly-Once。代码：[KafkaPipelineJob.java](../java-labs/src/main/java/com/flinkdocs/ch10/KafkaPipelineJob.java)。

方式一：本地运行（需 Kafka 运行，默认连接 `localhost:9092`、主题 `orders-input` / `orders-output`）：

```bash
cd java-labs
mvn -q compile exec:exec -Dexec.mainClass=com.flinkdocs.ch10.KafkaPipelineJob
```

方式二：提交到 Docker 集群：

```bash
cd java-labs
mvn -q clean package -DskipTests
cd ../docker
docker compose exec jobmanager ./bin/flink run \
  -c com.flinkdocs.ch10.KafkaPipelineJob \
  /opt/flink/java-labs/target/flink-labs-1.0.0.jar kafka:29092 orders-input orders-output
```

验证：先向 `orders-input` 生产一条消息，再消费 `orders-output`：

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:29092 --topic orders-output --from-beginning
```

预期看到整条 JSON 被转为大写（`map(String::toUpperCase)` 作用于原始字符串），例如：

```text
{"ORDER_ID":1,"USER_ID":"ALICE","AMOUNT":1500.00,"STATUS":"PAID"}
```

> 该作业从 `earliest` 位点消费 `orders-input`，实验 2 写入的消息也会被读取；同样需要等待 Checkpoint 完成后才能在 `orders-output` 中看到结果。验证后记得取消作业。

### 实验 4：新 Source API 与自定义 Sink V2

```bash
cd java-labs
mvn -q compile exec:exec -Dexec.mainClass=com.flinkdocs.ch10.NumberSequenceSourceJob
mvn -q compile exec:exec -Dexec.mainClass=com.flinkdocs.ch10.CustomSinkJob
```

代码：[NumberSequenceSourceJob.java](../java-labs/src/main/java/com/flinkdocs/ch10/NumberSequenceSourceJob.java)、[CustomSinkJob.java](../java-labs/src/main/java/com/flinkdocs/ch10/CustomSinkJob.java)。

预期输出：

```text
# NumberSequenceSourceJob：输出 1~20 及其平方，并行度 2，顺序可能交错
square> 1 的平方是 1
square> 2 的平方是 4
...
square> 20 的平方是 400
# CustomSinkJob：依次输出三条大写订单
[LoggingSink] ORDER-1
[LoggingSink] ORDER-2
[LoggingSink] ORDER-3
```

## 最佳实践 / 进阶技巧

- **版本对齐**：SQL 连接器用 `flink-sql-connector-*`，Java 用 `flink-connector-*`，版本必须与 Flink 匹配（本课程 Kafka 为 `5.1.0-2.3`）；升级 Flink 时同步核对连接器兼容矩阵。
- **Exactly-Once 参数联动**：Checkpoint 间隔、Checkpoint 超时、`transaction.timeout.ms` 与 Broker 的 `transaction.max.timeout.ms` 一起规划；事务超时应大于“Checkpoint 间隔 + 最长 Checkpoint 耗时”，且不超过 Broker 上限。
- **位点与 JSON 容错**：生产优先 `group-offsets`，首次上线或回放时显式使用 `earliest-offset` / `timestamp`；开启 `json.ignore-parse-errors` 时配合监控或旁路输出记录脏数据。
- **JDBC 连接器版本提示**：截至本课程编写时，官方 `flink-connector-jdbc` 最新发布线对应 Flink 1.20，Flink 2.x 使用前需核对官方下载页；本课程不提供无法保证运行的 JDBC 实验。

## 常见坑与排查

| 现象 | 原因与处理 |
| --- | --- |
| SQL 报 `Could not find any factory for identifier 'kafka'` | 镜像未包含 Kafka SQL 连接器；执行 `docker compose up -d --build --force-recreate` 重建，确认 `/opt/flink/lib/flink-sql-connector-kafka-5.1.0-2.3.jar` 存在 |
| Kafka Sink 启动报事务超时或 `InitProducerId` 失败 | 生产者 `transaction.timeout.ms` 大于 Broker 的 `transaction.max.timeout.ms`（默认 900000）；SQL 设置 `'properties.transaction.timeout.ms'='900000'`，Java 设置 `.setProperty("transaction.timeout.ms","900000")` |
| `EXACTLY_ONCE` 报错要求开启 Checkpoint | Exactly-Once 依赖 Checkpoint 两阶段提交；SQL 设置 `SET 'execution.checkpointing.interval' = '5s'`，Java 调用 `env.enableCheckpointing(...)` |
| 生产了消息但 `orders-output` 看不到数据 | Exactly-Once 需等 Checkpoint 完成才提交事务；确认作业仍在运行（`flink list -r`）、Checkpoint 是否成功、消费端是否加 `--from-beginning`、输入 `status` 是否为 `PAID` |
| 容器内作业连接 `localhost:9092` 超时 | 容器内应使用 `kafka:29092`；`localhost:9092` 只适用于宿主机工具或本地 Java 程序 |
| JSON 字段全为 `NULL` 或解析报错 | 字段名、大小写或类型不匹配；先用 `kafka-console-consumer.sh` 检查消息格式，必要时用 `CAST` 或调整表结构 |
| Filesystem 目录下看不到输出文件 | 确认 `path` 为容器内路径 `file:///opt/flink/data/...`，宿主机对应 `docker/data/`；批作业需等待结束提交，流作业需 Checkpoint 或文件滚动 |

## 本章小结

- 连接器是 Flink 与外部系统的桥梁：SQL 侧用 `CREATE TABLE ... WITH ('connector'=...)`，DataStream 侧用 `KafkaSource` / `KafkaSink` 等 Builder；Format 决定字节与表行之间的转换。
- Kafka SQL 源表核心选项：`topic`、`properties.bootstrap.servers`、`properties.group.id`、`scan.startup.mode`、`format`；目标表还包括 `sink.delivery-guarantee`、`sink.transactional-id-prefix` 与 `properties.transaction.timeout.ms`。
- Kafka Exactly-Once 依赖 Checkpoint 两阶段提交：数据在 Checkpoint 完成后才对外可见；`transaction.timeout.ms` 必须与 Broker 的 `transaction.max.timeout.ms` 对齐（本课程统一为 900000）。
- DataGen、Print、Filesystem、Blackhole 是开发调试与实验常用连接器；Filesystem 在批模式下作业结束时提交文件。
- Flink CDC 与 Paimon / Iceberg 数据湖集成需要额外引入 connector jar 并核对版本兼容性；自定义扩展使用新 Source API（FLIP-27，`env.fromSource`）与 Sink V2（`Sink` + `SinkWriter`），`NumberSequenceSource` 与 `LoggingSink` 是最小可运行示例。

## 自测题

1. **选择题**：Kafka SQL 源表希望从主题最早位点开始消费，`scan.startup.mode` 应设置为？
   A. `latest-offset`　B. `earliest-offset`　C. `group-offsets`　D. `timestamp`

2. **选择题**：Kafka SQL 目标表实现 Exactly-Once，下列哪项是必需的？
   A. `sink.delivery-guarantee` 设为 `exactly-once` 并开启 Checkpoint
   B. `scan.startup.mode` 设为 `earliest-offset`
   C. 使用 `print` 连接器验证输出
   D. 将并行度设为 1

3. **简答题**：为什么本课程的 Kafka Sink 要显式设置 `transaction.timeout.ms = 900000`，而不是使用默认值？

4. **操作题**：写出一个 Kafka SQL 目标表的 `WITH` 子句：主题 `orders-output`、容器内地址 `kafka:29092`、JSON 格式、Exactly-Once、事务前缀 `flink-labs-sql-kafka-`。

<details>
<summary>参考答案</summary>

1. **B**。`earliest-offset` 从每个分区最早位点开始；`group-offsets` 从消费者组已提交位点开始，`latest-offset` 只消费新数据。
2. **A**。Exactly-Once 依赖 Checkpoint 完成两阶段提交；`scan.startup.mode`、并行度与输出语义无关。
3. Kafka 生产者默认 `transaction.timeout.ms` 为 3600000（1 小时），而 Broker 默认 `transaction.max.timeout.ms` 为 900000（15 分钟）；生产者超时大于 Broker 上限会导致事务初始化失败，因此显式设为 900000 与 Broker 对齐。生产中还应保证该值大于“Checkpoint 间隔 + 最长 Checkpoint 耗时”。
4. 示例：

```sql
WITH (
    'connector' = 'kafka',
    'topic' = 'orders-output',
    'properties.bootstrap.servers' = 'kafka:29092',
    'format' = 'json',
    'sink.delivery-guarantee' = 'exactly-once',
    'sink.transactional-id-prefix' = 'flink-labs-sql-kafka-',
    'properties.transaction.timeout.ms' = '900000'
)
```

</details>

## 官方参考

- Flink 2.3 文档 · Kafka SQL Connector：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/connectors/table/kafka/>
- Flink 2.3 文档 · Kafka DataStream Connector：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/connectors/datastream/kafka/>
- Flink 2.3 文档 · Filesystem SQL Connector：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/connectors/table/filesystem/>
- Flink 2.3 文档 · DataGen SQL Connector：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/connectors/table/datagen/>
- Flink 2.3 文档 · DataStream Sources：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/datastream/sources/>
- Flink CDC 官方文档：<https://nightlies.apache.org/flink/flink-cdc-docs-stable/>
