# 附录：术语表与速查手册

> 本附录汇总课程中反复出现的术语、配置项、SQL / Java API 与常用命令，便于日常开发与面试复习。配置项与 API 以 **Apache Flink 2.3.1（Java 17）** 与仓库实验代码为准。

## 一、术语表

| 术语 | 英文 | 一句话解释 |
| --- | --- | --- |
| 作业管理器 | JobManager | 集群主节点，负责作业调度、资源申请、Checkpoint 协调与故障恢复。 |
| 任务管理器 | TaskManager | 工作节点，提供 Slot 并执行 Task，管理本地状态与网络缓冲。 |
| 任务槽 | Slot | TaskManager 上的资源划分单位，每个 Slot 提供固定份额的内存等资源，可运行一条算子链。 |
| 子任务 | Subtask | 算子按并行度拆分出的一个并行实例，运行在某个 Slot 中。 |
| 并行度 | Parallelism | 算子的并行实例数，决定算子的并发处理能力。 |
| 算子链 | Operator Chain | 将满足条件（同并行度、Forward 连接、同 Slot Sharing Group 等）的相邻算子合并为一个 Task，减少序列化与网络传输。 |
| 任务槽共享 | Task Slot Sharing | 同一作业的不同算子 Subtask 共享同一个 Slot，提高资源利用率；默认共享组下作业所需 Slot 数等于最大并行度。 |
| 会话模式 | Session Mode | 多个作业共享一个长期运行的集群，作业结束后集群继续运行。 |
| 应用模式 | Application Mode | 每个应用独占一个集群，`main()` 在集群上执行，作业生命周期与集群绑定；Flink 2.x 已移除 Per-Job 模式。 |
| 事件时间 | Event Time | 事件实际发生的时间，通常取自数据中的时间戳，结果确定且可重放。 |
| 处理时间 | Processing Time | 算子处理数据时的系统时间，实现简单但结果依赖处理时机。 |
| 水位线 | Watermark | 刻画事件时间进度的特殊标记，表示事件时间小于等于该值的数据应已到达，用于触发事件时间窗口。 |
| 窗口 | Window | 将无界流按时间或数量切分为有限区间进行聚合计算的机制。 |
| 窗口表值函数 | Window TVF | Flink SQL 中通过 `TABLE(TUMBLE/HOP/CUMULATE/SESSION(...))` 使用窗口的表值函数写法。 |
| 触发器 | Trigger | 决定窗口何时触发计算的组件，DataStream API 中可自定义。 |
| 驱逐器 | Evictor | 窗口触发前后从窗口中驱逐元素的组件，DataStream API 中可自定义。 |
| 允许迟到 | Allowed Lateness | 窗口触发后仍允许迟到数据进入并在其到达时再次触发窗口计算的时间范围。 |
| 键控状态 | Keyed State | 在 keyBy 之后的算子上使用、每个 key 一份的状态，支持 Value / List / Map / Reducing / Aggregating 等形式。 |
| 算子状态 | Operator State | 与 key 无关的算子级状态，常以 List / UnionList / Broadcast 形式存在，常用于 Source / Sink 保存偏移量。 |
| 广播状态 | Broadcast State | 由广播流写入、每个并行实例各持一份的状态，常用于动态规则与配置。 |
| 状态存活时间 | State TTL | 为状态设置存活时间，过期状态在读取或清理时被移除，防止状态无限增长。 |
| 状态后端 | StateBackend | 决定状态存放位置与 Checkpoint 方式的组件，Flink 2.x 通过 `state.backend.type` 选择 `hashmap` / `rocksdb` / `forst`。 |
| 堆内存状态后端 | HashMap StateBackend | 状态以对象形式保存在 JVM 堆内存，读写快，适合状态较小的场景，Checkpoint 为全量快照。 |
| 嵌入式 RocksDB 状态后端 | EmbeddedRocksDB StateBackend | 状态保存在 TaskManager 本地磁盘的嵌入式 RocksDB 中，支持增量 Checkpoint，适合大状态。 |
| ForSt 状态后端 | ForSt StateBackend | Flink 2.x 新增的存算分离状态后端，状态持久化到分布式文件系统，本地保留缓存，支持增量与快速恢复。 |
| 检查点 | Checkpoint | 周期性自动触发的状态快照，用于故障后恢复状态与源偏移，保证一致性。 |
| 保存点 | Savepoint | 用户主动触发、格式稳定的状态快照，用于作业升级、扩缩容、迁移与回滚。 |
| 屏障 | Barrier | Checkpoint 时注入数据流的特殊标记，随数据向下游传播，用于划分快照边界并对齐。 |
| 对齐 / 非对齐检查点 | Aligned / Unaligned Checkpoint | 对齐检查点等待所有输入通道的 Barrier 对齐后快照；非对齐检查点允许 Barrier 越过 in-flight 数据，反压时更快但状态更大。 |
| 精确一次 | Exactly-Once | 每条数据对结果的影响恰好一次；Flink 通过 Checkpoint、可重放 Source 与事务 / 幂等 Sink 实现端到端 Exactly-Once。 |
| 两阶段提交 | Two-Phase Commit | Checkpoint 期间 Sink 预提交事务，Checkpoint 完成时正式提交，失败则回滚。 |
| 变更日志 | Changelog | 变更日志流，行类型包括 `+I`（插入）、`-U`（更新前）、`+U`（更新后）、`-D`（删除）。 |
| 动态表 | Dynamic Table | 随数据到达持续变化的表；流可看作动态表的 changelog，动态表可转换为流。 |
| 时态连接 | Temporal Join | 按事件时间关联维表的历史版本（`FOR SYSTEM_TIME AS OF`），维表通常是带主键的版本表。 |
| 查找连接 | Lookup Join | 流表在运行时按 key 查询外部维表（如 JDBC / HBase），通常不把维表全量存入状态。 |
| 物化表 | Materialized Table | Flink 2.x 新增的物化表，统一流批刷新模式与新鲜度（freshness）定义，简化实时数仓链路。 |
| 变更日志转换 | FROM_CHANGELOG / TO_CHANGELOG | Flink 2.3 提供的 changelog 转换函数，用于在追加流与变更流之间转换，便于统一上下游变更语义。 |
| 复杂事件处理 | CEP | 从事件流中检测满足特定模式的事件序列，如连续多笔大额交易。 |
| 非确定有限自动机 | NFA | 非确定有限自动机，CEP 内部用于匹配事件模式的执行引擎。 |
| 模式匹配 | MATCH_RECOGNIZE | Flink SQL 中用于模式匹配的标准 SQL 语法，可定义 `PARTITION BY`、`ORDER BY`、`PATTERN`、`DEFINE`、`MEASURES`。 |
| 反压 | Backpressure | 下游处理慢于上游时对上游施加的压力，表现为下游缓冲占满、上游发送变慢。 |
| 信用制流控 | Credit-based Flow Control | Flink 网络栈的流控机制，下游按可用缓冲向上游发放 Credit，上游只在 Credit 范围内发送数据。 |
| 微批 | MiniBatch | SQL 流聚合的微批优化，在访问状态前缓存一小批数据，减少状态读写，用延迟换吞吐。 |
| 两阶段聚合 | Two-phase Aggregation | 先本地预聚合再全局聚合，用于缓解 `COUNT(DISTINCT)` 等场景的热点与倾斜。 |
| Kubernetes Operator | Kubernetes Operator | 在 Kubernetes 上以 CRD 与控制器方式管理 Flink 作业生命周期（提交、升级、Savepoint、扩缩容）的组件。 |
| 工作负载身份 | Workload Identity | GCP 提供的无密钥身份机制，让 Kubernetes 工作负载（如 Flink Pod）以最小权限访问 GCP 资源，避免使用静态密钥。 |

## 二、配置项速查表

配置项可在 `config.yaml`（Docker 环境通过 `FLINK_PROPERTIES`）中设置，也可在 SQL Client 会话中通过 `SET 'key' = 'value';` 设置（只对当前会话提交的作业生效）。

| 配置项 | 作用 | 常用取值 / 示例 |
| --- | --- | --- |
| `jobmanager.rpc.address` | JobManager RPC 地址 | Standalone 下填 JobManager 主机名，实验环境为 `jobmanager` |
| `jobmanager.memory.process.size` | JobManager 进程总内存 | `1600m` |
| `taskmanager.numberOfTaskSlots` | 每个 TaskManager 的 Slot 数 | `4` |
| `taskmanager.memory.process.size` | TaskManager 进程总内存 | `2048m` |
| `state.backend.type` | 状态后端类型 | `hashmap` / `rocksdb` / `forst` |
| `state.checkpoints.dir` | Checkpoint 存储目录 | `file:///opt/flink/checkpoints` 或 `s3://...` |
| `state.savepoints.dir` | Savepoint 默认存储目录 | `file:///opt/flink/savepoints` 或 `s3://...` |
| `execution.checkpointing.interval` | Checkpoint 触发间隔 | `5s` / `10s` |
| `execution.checkpointing.mode` | Checkpoint 一致性语义 | `EXACTLY_ONCE` / `AT_LEAST_ONCE` |
| `execution.checkpointing.timeout` | Checkpoint 超时时间 | `60s` / `10min` |
| `execution.checkpointing.min-pause` | 两次 Checkpoint 之间的最小间隔 | `2s` / `5s` |
| `execution.checkpointing.max-concurrent-checkpoints` | 最大并发 Checkpoint 数 | `1` |
| `execution.checkpointing.unaligned.enabled` | 是否开启 Unaligned Checkpoint | `true` / `false` |
| `execution.checkpointing.externalized-checkpoint-retention` | 外部化 Checkpoint 保留策略 | `RETAIN_ON_CANCELLATION` / `DELETE_ON_CANCELLATION` |
| `restart-strategy.type` | 重启策略类型 | `fixed-delay` / `exponential-delay` / `failure-rate` / `none` |
| `restart-strategy.fixed-delay.attempts` | 固定延迟重启最大尝试次数 | `3` |
| `restart-strategy.fixed-delay.delay` | 固定延迟重启间隔 | `5s` |
| `metrics.reporter.prom.factory.class` | Prometheus Reporter 工厂类 | `org.apache.flink.metrics.prometheus.PrometheusReporterFactory` |
| `metrics.reporter.prom.port` | Prometheus 指标暴露端口 | `9249` |
| `high-availability.type` | 高可用模式 | `kubernetes` / `zookeeper` |
| `high-availability.storageDir` | 高可用元数据存储目录 | `s3://...` / `hdfs://...` |
| `table.exec.state.ttl` | 流作业聚合 / 连接等状态的空闲过期时间 | `10 s` / `1 h` |
| `table.exec.mini-batch.enabled` | 是否开启 MiniBatch | `true` / `false` |
| `table.exec.mini-batch.allow-latency` | MiniBatch 最大等待延迟 | `2 s` |
| `table.exec.mini-batch.size` | MiniBatch 单批最大记录数 | `5000` |
| `table.optimizer.agg-phase-strategy` | 聚合阶段策略 | `TWO_PHASE` / `ONE_PHASE` / `AUTO` |
| `table.optimizer.distinct-agg.split.enabled` | 是否拆分 distinct 聚合 | `true` / `false` |
| `pipeline.operator-chaining` | 是否启用算子链 | `true` / `false` |
| `execution.runtime-mode` | 执行模式 | `streaming` / `batch` / `auto` |
| `parallelism.default` | 默认并行度 | `1` |
| `execution.savepoint.path` | SQL 会话从 Savepoint 恢复的路径 | `file:///opt/flink/savepoints/savepoint-xxxx` |

## 三、Flink SQL 速查

### 1. DDL 模板

```sql
-- Kafka 源表（含 Watermark；JSON 时间字符串用计算列显式转 TIMESTAMP）
CREATE TABLE ods_orders (
    order_id BIGINT, user_id STRING, category STRING,
    amount DECIMAL(10, 2), status STRING, order_time STRING,
    event_time AS TO_TIMESTAMP(order_time, 'yyyy-MM-dd HH:mm:ss'),
    WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND
) WITH (
    'connector' = 'kafka', 'topic' = 'ods_orders',
    'properties.bootstrap.servers' = 'kafka:29092',
    'properties.group.id' = 'flink-labs-ecommerce-ods',
    'scan.startup.mode' = 'earliest-offset', 'format' = 'json'
);
-- 说明：Flink JSON Format 直接解析 TIMESTAMP 字段时要求毫秒格式（如 2026-12-19 10:00:01.000）；
--       若消息不带毫秒，声明为 STRING + TO_TIMESTAMP 计算列更稳妥（见第 18 章）。

-- Kafka Sink（Exactly-Once）
CREATE TABLE kafka_sink (
    order_id BIGINT, user_id STRING, amount DECIMAL(10, 2), level STRING
) WITH (
    'connector' = 'kafka', 'topic' = 'orders-output',
    'properties.bootstrap.servers' = 'kafka:29092', 'format' = 'json',
    'sink.delivery-guarantee' = 'exactly-once',
    'sink.transactional-id-prefix' = 'flink-labs-sql-kafka-',
    'properties.transaction.timeout.ms' = '900000'
);

-- print / datagen
CREATE TABLE sink_print (id BIGINT, name STRING) WITH ('connector' = 'print');
CREATE TABLE source_gen (order_id BIGINT, amount DECIMAL(10, 2)) WITH (
    'connector' = 'datagen', 'number-of-rows' = '10',
    'fields.order_id.kind' = 'sequence', 'fields.order_id.start' = '1',
    'fields.order_id.end' = '10', 'fields.amount.min' = '10', 'fields.amount.max' = '500'
);
```

### 2. 窗口 TVF

```sql
-- 滚动：10 秒；滑动：大小 10 秒、步长 5 秒；累积：步长 5 秒、最大 10 秒；会话：间隔 5 秒
SELECT window_start, window_end, category, COUNT(*), SUM(amount)
FROM TABLE(TUMBLE(TABLE dwd_orders, DESCRIPTOR(event_time), INTERVAL '10' SECOND))
GROUP BY window_start, window_end, category;

FROM TABLE(HOP(TABLE events, DESCRIPTOR(event_time), INTERVAL '5' SECOND, INTERVAL '10' SECOND));
FROM TABLE(CUMULATE(TABLE events, DESCRIPTOR(event_time), INTERVAL '5' SECOND, INTERVAL '10' SECOND));
FROM TABLE(SESSION(TABLE events, DESCRIPTOR(event_time), INTERVAL '5' SECOND));
```

### 3. TopN、去重与模式匹配

```sql
-- 窗口 TopN：每个 10 秒窗口内销售额前 2 的品类
SELECT window_start, window_end, category, total_amount, rn FROM (
    SELECT window_start, window_end, category, total_amount,
           ROW_NUMBER() OVER (PARTITION BY window_start, window_end ORDER BY total_amount DESC) AS rn
    FROM (
        SELECT window_start, window_end, category, SUM(amount) AS total_amount
        FROM TABLE(TUMBLE(TABLE orders, DESCRIPTOR(order_time), INTERVAL '10' SECOND))
        GROUP BY window_start, window_end, category
    )
) WHERE rn <= 2;

-- 去重：按 order_id 取最新一条
SELECT order_id, user_id, amount, update_time FROM (
    SELECT order_id, user_id, amount, update_time,
           ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY update_time DESC) AS rn
    FROM orders
) WHERE rn = 1;

-- 模式匹配：连续 3 笔金额 > 1000 的交易（流模式下可加 WITHIN INTERVAL '1' MINUTE）
SELECT * FROM transactions
MATCH_RECOGNIZE (
    PARTITION BY user_id ORDER BY tx_time
    MEASURES FIRST(tx_time) AS start_time, LAST(tx_time) AS end_time,
             COUNT(*) AS tx_cnt, SUM(amount) AS total_amt
    ONE ROW PER MATCH
    PATTERN (A B C)
    DEFINE A AS amount > 1000, B AS amount > 1000, C AS amount > 1000
);
```

### 4. 常用函数

| 类别 | 函数 | 示例 |
| --- | --- | --- |
| 字符串 | `UPPER` / `CONCAT` / `SUBSTRING` / `REGEXP_REPLACE` | `REGEXP_REPLACE('138-1234-5678', '-', '')` |
| 数学 | `ROUND` / `ABS` | `ROUND(3.14159, 2)` |
| 条件 | `CASE WHEN` / `IF` / `COALESCE` | `COALESCE(CAST(NULL AS STRING), 'default')` |
| 时间 | `CURRENT_TIMESTAMP` / `TIMESTAMPDIFF` | `TIMESTAMPDIFF(MINUTE, ts1, ts2)` |
| 类型转换 | `CAST` | `CAST('123' AS INT)` |
| 聚合 | `COUNT` / `SUM` / `AVG` / `MAX` / `MIN` | `COUNT(CASE WHEN amount >= 500 THEN 1 END)` |
| 窗口 / 排名 | `ROW_NUMBER` / `window_start` / `window_end` | `ROW_NUMBER() OVER (PARTITION BY ... ORDER BY ...)` |

## 四、Java DataStream / Table API 速查

### 1. 执行环境与 Source / Sink

```java
StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
env.setParallelism(1);

DataStream<String> lines = env.fromData("hello flink", "hello world");   // 内存数据源
DataStream<String> kafka = env.fromSource(kafkaSource, WatermarkStrategy.noWatermarks(), "kafka-source");
lines.print("out");
kafka.sinkTo(kafkaSink);
env.execute("JobName");
```

### 2. Watermark 与窗口

```java
WatermarkStrategy<UserEvent> strategy = WatermarkStrategy
        .<UserEvent>forBoundedOutOfOrderness(Duration.ofSeconds(2))
        .withTimestampAssigner((event, recordTimestamp) -> event.timestamp)
        .withIdleness(Duration.ofSeconds(10));

events.assignTimestampsAndWatermarks(strategy)
      .keyBy(e -> e.user)
      .window(TumblingEventTimeWindows.of(Duration.ofSeconds(10)))
      .aggregate(new RevenueAggregate(), new WindowResultFunction());
```

`WatermarkStrategy` 常用工厂方法：`forMonotonousTimestamps()`、`forBoundedOutOfOrderness(Duration)`、`noWatermarks()`。

### 3. ProcessFunction、状态与 TTL

```java
public static class MyFunction extends KeyedProcessFunction<String, UserEvent, String> {
    private transient ValueState<Long> countState;
    private transient ListState<String> recentActions;

    @Override
    public void open(OpenContext openContext) {
        countState = getRuntimeContext().getState(new ValueStateDescriptor<>("count", Long.class));
        recentActions = getRuntimeContext().getListState(new ListStateDescriptor<>("recent", String.class));
    }

    @Override
    public void processElement(UserEvent value, Context ctx, Collector<String> out) throws Exception {
        // 状态读写：countState.value() / update() / clear()
        // 事件时间定时器：ctx.timerService().registerEventTimeTimer(ts) / deleteEventTimeTimer(ts)
    }

    @Override
    public void onTimer(long timestamp, OnTimerContext ctx, Collector<String> out) throws Exception { }
}
```
```

```java
StateTtlConfig ttlConfig = StateTtlConfig.newBuilder(Duration.ofSeconds(10))
        .setUpdateType(StateTtlConfig.UpdateType.OnCreateAndWrite)
        .setStateVisibility(StateTtlConfig.StateVisibility.NeverReturnExpired)
        .build();
ValueStateDescriptor<Boolean> descriptor = new ValueStateDescriptor<>("seen", Boolean.class);
descriptor.enableTimeToLive(ttlConfig);
```

广播状态：`rules.broadcast(ruleDescriptor)` 得到 `BroadcastStream`，事件流 `keyBy` 后 `.connect(broadcastRules).process(new KeyedBroadcastProcessFunction<...>() {...})`，在 `processElement` 中用 `ctx.getBroadcastState(ruleDescriptor)` 读取规则，在 `processBroadcastElement` 中写入规则。

### 4. Checkpoint、状态后端与重启策略

```java
Configuration config = new Configuration();
config.set(CheckpointingOptions.CHECKPOINTING_INTERVAL, Duration.ofSeconds(5));
config.set(CheckpointingOptions.CHECKPOINTING_CONSISTENCY_MODE, CheckpointingMode.EXACTLY_ONCE);
config.set(CheckpointingOptions.MIN_PAUSE_BETWEEN_CHECKPOINTS, Duration.ofSeconds(2));
config.set(CheckpointingOptions.CHECKPOINTING_TIMEOUT, Duration.ofSeconds(60));
config.set(CheckpointingOptions.MAX_CONCURRENT_CHECKPOINTS, 1);
config.set(CheckpointingOptions.EXTERNALIZED_CHECKPOINT_RETENTION, ExternalizedCheckpointRetention.RETAIN_ON_CANCELLATION);
config.set(CheckpointingOptions.CHECKPOINT_STORAGE, "filesystem");
config.set(CheckpointingOptions.CHECKPOINTS_DIRECTORY, "file:///opt/flink/checkpoints");
config.set(StateBackendOptions.STATE_BACKEND, "hashmap");   // hashmap | rocksdb | forst
config.set(RestartStrategyOptions.RESTART_STRATEGY, "fixed-delay");
config.set(RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_ATTEMPTS, 3);
config.set(RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_DELAY, Duration.ofSeconds(5));
StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment(config);
env.enableCheckpointing(5_000, CheckpointingMode.EXACTLY_ONCE);
```

### 5. KafkaSource / KafkaSink（Exactly-Once）

```java
KafkaSource<String> source = KafkaSource.<String>builder()
        .setBootstrapServers("kafka:29092").setTopics("orders-input").setGroupId("flink-labs-kafka-pipeline")
        .setStartingOffsets(OffsetsInitializer.earliest())
        .setValueOnlyDeserializer(new SimpleStringSchema()).build();

KafkaSink<String> sink = KafkaSink.<String>builder()
        .setBootstrapServers("kafka:29092")
        .setRecordSerializer(KafkaRecordSerializationSchema.builder()
                .setTopic("orders-output").setValueSerializationSchema(new SimpleStringSchema()).build())
        .setDeliveryGuarantee(DeliveryGuarantee.EXACTLY_ONCE)
        .setTransactionalIdPrefix("flink-labs-kafka-pipeline-")
        .setProperty("transaction.timeout.ms", "900000").build();
```

### 6. CEP

```java
Pattern<Transaction, ?> pattern = Pattern.<Transaction>begin("first")
        .where(new SimpleCondition<Transaction>() {
            @Override public boolean filter(Transaction tx) { return tx.amount > 1000; }
        })
        .followedBy("second").where(/* 同上 */)
        .followedBy("third").where(/* 同上 */)
        .within(Duration.ofMinutes(1));
PatternStream<Transaction> patternStream = CEP.pattern(timed.keyBy(tx -> tx.user), pattern);
DataStream<String> alerts = patternStream.select(matched -> /* 组装告警 */ "");
```

### 7. Table API 与其他常用写法

```java
TableEnvironment tEnv = TableEnvironment.create(EnvironmentSettings.inBatchMode());
Table users = tEnv.fromValues(
        DataTypes.ROW(DataTypes.FIELD("user_id", DataTypes.BIGINT()), DataTypes.FIELD("name", DataTypes.STRING())),
        Row.of(1L, "Alice"));
tEnv.createTemporaryView("users", users);
tEnv.createTemporarySystemFunction("mask_phone", MaskPhoneFunction.class); // ScalarFunction / TableFunction
tEnv.executeSql("SELECT * FROM users").print();
```

其他写法：侧输出用 `new OutputTag<>("fraud-order", TypeInformation.of(Order.class))`、`ctx.output(tag, value)`、`normal.getSideOutput(tag)`；自定义 Sink 实现 `Sink<T>` 与 `SinkWriter<T>`（`createWriter(WriterInitContext)`、`write` / `flush` / `close`）。

## 五、命令速查

以下命令默认在 `docker/` 目录执行。

### 1. Docker Compose

```bash
docker compose up -d --build                    # 构建并启动 JobManager / TaskManager / Kafka
docker compose ps                               # 查看服务状态
docker compose logs -f taskmanager              # TaskManager 日志（print 输出）
docker compose --profile monitoring up -d       # Prometheus(9090) + Grafana(3000, admin/admin)
docker compose down                             # 停止（保留数据卷）
docker compose down -v                          # 停止并清理数据卷
```

### 2. Flink CLI

```bash
./bin/flink list -r                             # 运行中的作业
./bin/flink cancel <job-id>                     # 取消作业
./bin/flink savepoint <job-id> file:///opt/flink/savepoints
./bin/flink stop --savepointPath file:///opt/flink/savepoints <job-id>
./bin/flink run -c <主类> /opt/flink/java-labs/target/flink-labs-1.0.0.jar
./bin/flink run -s file:///opt/flink/savepoints/savepoint-xxxx -c <主类> /opt/flink/java-labs/target/flink-labs-1.0.0.jar
```

### 3. SQL Client

```bash
docker compose exec -T jobmanager ./bin/sql-client.sh -f /opt/sql-labs/03-quickstart/01-hello-datagen.sql
docker compose exec jobmanager ./bin/sql-client.sh      # 交互式
```

```sql
HELP;                                               -- 查看帮助
SHOW;                                               -- 查看当前会话配置
SET 'execution.runtime-mode' = 'streaming';         -- 设置会话配置
SET 'sql-client.execution.result-mode' = 'tableau'; -- tableau / changelog / table
QUIT;                                               -- 退出
```

### 4. Kafka 工具（容器内）

```bash
/opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:29092 --list
/opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:29092 \
  --create --if-not-exists --topic ods_orders --partitions 3 --replication-factor 1
/opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:29092 --topic ods_orders
/opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:29092 --topic ods_orders --from-beginning
```

容器外前缀：`docker compose exec kafka /opt/kafka/bin/...`；宿主机地址 `localhost:9092`，Flink 容器内地址 `kafka:29092`。

### 5. Maven（java-labs）

```bash
mvn -q test                                     # 运行全部单元测试
mvn -q test -Dtest=WordCountJobTest             # 单个测试类
mvn -q compile exec:exec -Dexec.mainClass=com.flinkdocs.ch03.WordCountJob
mvn -q clean package -DskipTests                # 打包薄 Jar
```

## 六、官方与社区资源

- Apache Flink 官网：<https://flink.apache.org/>
- Flink 2.3 官方文档：<https://nightlies.apache.org/flink/flink-docs-release-2.3/>
- Flink 2.3 中文文档：<https://nightlies.apache.org/flink/flink-docs-release-2.3/zh/>
- Flink 2.3 文档 · SQL 参考：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/table/sql/overview/>
- Flink 2.3 文档 · Checkpointing：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/ops/state/checkpoints/>
- Flink 2.3 文档 · Savepoints：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/ops/state/savepoints/>
- Flink 2.3 文档 · Metrics Reporter：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/deployment/metric_reporters/>
- Flink Improvement Proposals（FLIP）：<https://cwiki.apache.org/confluence/display/FLINK/Flink+Improvement+Proposals>
- Apache Flink GitHub 源码：<https://github.com/apache/flink>
- Flink 官方博客与 Release Notes：<https://flink.apache.org/blog/>
- Flink 社区：<https://flink.apache.org/community/>
- Flink Kubernetes Operator 文档：<https://nightlies.apache.org/flink/flink-kubernetes-operator-docs-main/>
- Flink CDC 文档：<https://nightlies.apache.org/flink/flink-cdc-docs-stable/>
- Apache Kafka 文档：<https://kafka.apache.org/documentation/>
- Apache Paimon 文档：<https://paimon.apache.org/docs/master/>
- Apache Iceberg 文档：<https://iceberg.apache.org/docs/latest/>
