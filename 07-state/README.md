# 第 07 章 状态管理

> 所属阶段：阶段二 · 核心能力 ｜ 难度：⭐⭐ ｜ 前置章节：[第 04 章 DataStream API 基础](../04-datastream-basics/README.md)、[第 06 章 时间语义、Watermark 与窗口](../06-time-watermark/README.md)

## 学习目标

学完本章，你将能够：

- 区分无状态与有状态计算，说明 Flink 为什么需要状态
- 区分 Keyed State 与 Operator State，掌握五种 Keyed State 与三种 Operator State
- 使用 `KeyedBroadcastProcessFunction` / `BroadcastProcessFunction` 实现广播状态
- 掌握 State TTL 的配置方式，并为 SQL 聚合状态设置 `table.exec.state.ttl`
- 对比 HashMap、EmbeddedRocksDB、ForSt 三种 StateBackend 的适用场景与配置方式
- 了解状态序列化、Schema Evolution、State Processor API 与状态大小治理方法

## 本章导读

`map`、`filter` 是无状态的，但真正有价值的流处理几乎都是有状态的：按用户累计金额、按订单去重、维护最近 N 次行为、根据动态规则告警、记录 Kafka 消费位点。状态也是 Flink 容错的基础：Checkpoint 快照的核心内容就是状态，Savepoint 保存和恢复的也是状态。状态类型、存储位置、过期清理与序列化方式，直接决定作业能否稳定运行、故障后能否恢复、扩缩容后状态能否正确重分配。

```mermaid
flowchart TB
    subgraph State["Flink 状态分类"]
        KS["Keyed State<br/>只能用于 KeyedStream"]
        OS["Operator State<br/>作用于非 Keyed 算子"]
        subgraph KST["Keyed State 类型"]
            V["ValueState"]
            L["ListState"]
            M["MapState"]
            R["ReducingState"]
            AG["AggregatingState"]
        end
        subgraph OST["Operator State 类型"]
            OL["ListState"]
            UL["UnionListState"]
            BS["BroadcastState"]
        end
        KS --> KST
        OS --> OST
    end
    subgraph Backend["StateBackend"]
        HM["hashmap<br/>JVM 堆内存"]
        RD["rocksdb<br/>本地磁盘 / 增量快照"]
        FS["forst<br/>存算分离（2.x 新增）"]
    end
    KS --> Backend
    OS --> Backend
    Backend --> CP["Checkpoint / Savepoint"]
```

## 一、有状态计算与状态分类

| 计算类型 | 示例 | 是否需要状态 |
| --- | --- | --- |
| 无状态转换 | `map`、`flatMap`、`filter` | 不需要，每条记录独立处理 |
| 聚合统计 | 按用户累计订单数与金额 | 需要，保存每个用户的累加结果 |
| 去重 | 相同订单只处理一次 | 需要，记录已处理的 key |
| 窗口计算 | 10 秒滚动窗口聚合 | 需要，保存窗口累加器与定时器 |
| 规则匹配 | 动态阈值告警 | 需要，保存规则集 |
| Source / Sink | Kafka 消费位点、事务状态 | 需要，保证故障恢复后不丢不重 |

| 维度 | Keyed State | Operator State |
| --- | --- | --- |
| 作用范围 | 只能用于 `keyBy` 之后的 `KeyedStream` 算子 | 可用于所有算子，不要求 keyBy |
| 状态粒度 | 每个 key 一份状态，逻辑上按 key 隔离 | 每个算子并行实例一份状态 |
| 状态类型 | ValueState、ListState、MapState、ReducingState、AggregatingState | ListState、UnionListState、BroadcastState |
| 扩缩容重分配 | 按 key group 自动重分配 | ListState 按 split 重新分配；UnionListState 全量广播；BroadcastState 每个实例一份 |
| 典型场景 | 用户维度累计、去重、窗口、定时器 | Source 位点、Sink 事务、全局配置/规则 |

> Keyed State 只能在 `keyBy` 之后的 keyed 算子中使用；普通 `ProcessFunction`、`RichMapFunction` 只能使用 Operator State。

## 二、Keyed State

| 类型 | 描述 | 常用方法 | 典型场景 |
| --- | --- | --- | --- |
| `ValueState<T>` | 保存单个值 | `value()`、`update(T)`、`clear()` | 累计金额、计数、最近时间戳、去重标记 |
| `ListState<T>` | 保存元素列表 | `add(T)`、`addAll(List)`、`update(List)`、`get()` | 最近 N 次行为、待处理队列 |
| `MapState<K, V>` | 保存键值映射 | `put`、`get`、`remove`、`contains`、`entries` | 每个用户的商品偏好、按维度细分统计 |
| `ReducingState<T>` | 保存归约后的单个值 | `add(T)`、`get()` | 只关心聚合结果、无需遍历元素 |
| `AggregatingState<IN, OUT>` | 保存聚合累加器并输出结果 | `add(IN)`、`get()` | 自定义累加器类型，如平均值、TopN 统计 |

Keyed State 必须在算子的 `open(OpenContext)` 中通过 `RuntimeContext` 获取，并指定状态描述符：

```java
public class RunningTotalFunction extends KeyedProcessFunction<String, UserEvent, String> {
    private transient ValueState<Long> countState;
    private transient ValueState<Double> totalState;

    @Override
    public void open(OpenContext openContext) {
        countState = getRuntimeContext().getState(new ValueStateDescriptor<>("count", Long.class));
        totalState = getRuntimeContext().getState(new ValueStateDescriptor<>("total", Double.class));
    }

    @Override
    public void processElement(UserEvent value, Context ctx, Collector<String> out) throws Exception {
        long count = countState.value() == null ? 0L : countState.value();
        double total = totalState.value() == null ? 0.0 : totalState.value();
        countState.update(count + 1);
        totalState.update(total + value.amount);
        out.collect(ctx.getCurrentKey() + " count=" + (count + 1) + " total=" + (total + value.amount));
    }
}
```

要点：状态描述符的**名称**是状态在 Checkpoint / Savepoint 中的标识，上线后不要随意修改；状态对象是 `transient` 的；`open` 在 Flink 2.x 中签名为 `open(OpenContext)`；`ListState.get()` 返回可迭代视图，修改时通常先读出到列表再 `update(...)`。

![Keyed State：相同 key 路由到同一个 Subtask（动图）](../assets/animations/state-keyby.gif)

> **动图演示**：`keyBy` 按 `hash(key) % 并行度` 将事件路由到固定的 Subtask，`ValueState` 只在对应 Subtask 内读写该 key 的状态；同一个 key 的多次事件总是落到同一个 Subtask，这就是 Keyed State 能做本地状态访问的原因。

### Key Group 与扩缩容

Flink 将 key 空间划分为若干 Key Group（数量由 `maxParallelism` 决定，默认通常为 128；若并行度超过 128 则向上取整到 2 的幂），每个 key 按哈希映射到 key group，每个并行实例负责一段连续的 key group。例如并行度为 2 时，Subtask 0 负责 Key Group 0..63，Subtask 1 负责 Key Group 64..127。

从 Savepoint 恢复并把并行度从 2 调整为 4 时，Flink 按 key group 重新分配状态，不会拆分同一个 key 的状态。因此 Keyed State 天然支持扩缩容，前提是 `maxParallelism` 足够大且算子 UID、状态名称、类型保持一致。

## 三、Operator State 与 Broadcast State

Operator State 绑定在算子并行实例上，不按 key 隔离。实现 `CheckpointedFunction` 即可参与状态快照：

```java
public class StatefulMapFunction extends RichMapFunction<String, String>
        implements CheckpointedFunction {

    private ListState<String> bufferState;

    @Override
    public void initializeState(FunctionInitializationContext context) throws Exception {
        bufferState = context.getOperatorStateStore()
                .getListState(new ListStateDescriptor<>("buffer", String.class));
    }

    @Override
    public void snapshotState(FunctionSnapshotContext context) throws Exception {
        // 将当前算子实例的状态写入 bufferState
    }

    @Override
    public String map(String value) throws Exception {
        return value;
    }
}
```

| 形态 | 获取方式 | 重分配行为 |
| --- | --- | --- |
| `ListState` | `getListState(descriptor)` | 扩缩容时按元素或 split 重新分配（Even-split） |
| `UnionListState` | `getUnionListState(descriptor)` | 每个并行实例拿到完整列表，适合全局配置 |
| `BroadcastState` | 通过 `BroadcastStream` 连接获得 | 每个并行实例持有一份完整副本 |

### Broadcast State

Broadcast State 用于“一条动态规则流 + 一条业务事件流”的场景：规则流广播到下游所有并行实例，每个实例保存完整规则集；事件流按 key 分区，用本地规则副本做匹配。

```mermaid
flowchart LR
    R["规则流<br/>Rule(action, threshold)"] --> B["broadcast(ruleDescriptor)"]
    E["事件流<br/>UserEvent"] --> K["keyBy(user)"]
    B --> P["KeyedBroadcastProcessFunction"]
    K --> P
    P --> S1["Subtask 0<br/>BroadcastState 完整副本"]
    P --> S2["Subtask 1<br/>BroadcastState 完整副本"]
    S1 --> O["告警输出"]
    S2 --> O
```

使用约束：

- Broadcast State 只能通过 `MapStateDescriptor` 描述，底层是 `MapState`；
- 必须用 `BroadcastStream` 与另一条流 `connect`，再调用 `process(...)`；
- 事件侧（`processElement`）只能读取 `ReadOnlyBroadcastState`，**不能修改**；只有广播侧（`processBroadcastElement`）可以写入；
- 广播侧在每个并行实例上都会执行，写入逻辑必须确定，使所有实例得到一致的规则副本；
- 广播状态会随 Checkpoint 快照，恢复后规则仍在；规则集不宜过大，否则每个实例都占一份内存。

## 四、State TTL

流作业的 key 基数可能持续增长，如果状态永不过期，会导致内存或磁盘膨胀、Checkpoint 变慢甚至 OOM。State TTL 为状态条目设置空闲过期时间。

```java
StateTtlConfig ttlConfig = StateTtlConfig
        .newBuilder(Duration.ofSeconds(10))
        // 仅在创建与写入时更新过期时间
        .setUpdateType(StateTtlConfig.UpdateType.OnCreateAndWrite)
        // 过期但尚未清理的状态也绝不返回给用户
        .setStateVisibility(StateTtlConfig.StateVisibility.NeverReturnExpired)
        .build();

ValueStateDescriptor<Boolean> descriptor = new ValueStateDescriptor<>("seen", Boolean.class);
descriptor.enableTimeToLive(ttlConfig);
ValueState<Boolean> seen = getRuntimeContext().getState(descriptor);
```

| 配置项 | 取值 | 含义 |
| --- | --- | --- |
| `UpdateType` | `OnCreateAndWrite` | 仅在创建和写入时刷新过期时间，读取不刷新 |
| `UpdateType` | `OnReadAndWrite` | 读取和写入都会刷新过期时间 |
| `StateVisibility` | `NeverReturnExpired` | 已过期但尚未物理清理的状态也绝不返回给用户 |
| `StateVisibility` | `ReturnExpiredIfNotCleanedUp` | 过期但尚未清理时仍可能返回 |

要点：TTL 计时基于**处理时间**（系统时钟），与事件时间 Watermark 无关；过期状态不是立刻物理删除，而是在读取、写入或后台清理时处理，RocksDB 等后端可结合 compaction 清理；SQL 作业使用 `SET 'table.exec.state.ttl' = '10 s';` 控制聚合、去重、连接等算子的空闲状态过期时间。

## 五、StateBackend：状态存在哪里

StateBackend 决定状态在运行时存储在哪里、如何快照与恢复。Flink 2.3 通过配置项 `state.backend.type` 指定：

| StateBackend | 配置值 | 存储位置 | 优点 | 局限 | 适用场景 |
| --- | --- | --- | --- | --- | --- |
| HashMapStateBackend | `hashmap` | JVM 堆内存 | 读写最快、延迟最低，默认后端 | 状态受 TaskManager 内存限制；快照为全量 | 中小状态、低延迟 |
| EmbeddedRocksDBStateBackend | `rocksdb` | 本地磁盘（RocksDB） | 支持远超内存的大状态；支持增量 Checkpoint | 需要序列化读写，性能低于堆后端；依赖本地磁盘 | 大状态、长窗口、海量 key |
| ForSt（存算分离） | `forst` | 分布式文件系统等远程存储 | Flink 2.x 新增，计算与存储分离，便于弹性扩缩容 | 依赖远程存储，配置与运维要求更高 | 云原生、存算分离、超大规模状态 |

```mermaid
flowchart TB
    subgraph TM["TaskManager 进程"]
        HP["HashMapStateBackend<br/>状态对象在 JVM 堆内存"]
        RDB["EmbeddedRocksDBStateBackend<br/>状态存本地磁盘（RocksDB）"]
        FORST["ForSt<br/>存算分离，状态存远程存储"]
    end
    HP -->|"全量快照"| CP["Checkpoint / Savepoint 存储<br/>HDFS / S3 / GCS / 本地目录"]
    RDB -->|"全量或增量快照"| CP
    FORST -->|"状态持久化到远程存储"| CP
```

Flink 2.x 不再使用 `env.setStateBackend(...)`，统一通过配置设置：

```yaml
# config.yaml / FLINK_PROPERTIES
state.backend.type: hashmap          # hashmap | rocksdb | forst
state.checkpoints.dir: file:///opt/flink/checkpoints
state.savepoints.dir: file:///opt/flink/savepoints
```

```sql
-- SQL Client
SET 'state.backend.type' = 'hashmap';   -- 或 rocksdb / forst
```

```java
// Java：Configuration + StateBackendOptions
Configuration config = new Configuration();
config.set(StateBackendOptions.STATE_BACKEND, "hashmap");
StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment(config);
```

## 六、状态序列化、Schema Evolution 与 State Processor API

Flink 使用 `TypeInformation` 为状态选择序列化器：

- **POJO**：public 类、public 无参构造、字段为 public 或提供 getter/setter 的类会被识别为 POJO，使用 PojoSerializer，性能好且支持一定程度的字段演进；[UserEvent.java](../java-labs/src/main/java/com/flinkdocs/common/UserEvent.java) 就是标准 POJO。
- **基础类型与集合**：String、Long、Double、List、Map 等使用内置序列化器。
- **Kryo**：无法识别为 POJO 的类会回退到 Kryo，性能与兼容性较差，建议改为 POJO 或显式提供类型信息。
- **Avro / Protobuf**：使用专用序列化器，适合需要 Schema 演进的复杂结构。

状态在 Checkpoint / Savepoint 中按“算子 UID + 状态名称 + 状态类型 + 序列化器”识别，恢复时必须保持一致。常见变更影响：

| 变更 | 是否通常可恢复 | 说明 |
| --- | --- | --- |
| 新增/删除可选字段 | 视序列化器而定 | POJO 增删字段通常有一定兼容性，但需测试验证；Avro 按 Schema 演进规则处理 |
| 修改字段类型 | 通常不兼容 | 如 `Long` 改为 `String`，需要迁移或重写状态 |
| 修改状态名称/状态类型 | 不兼容 | 恢复时找不到旧状态或类型不匹配 |
| 更换 StateBackend | 通常可恢复 | 通过 Savepoint 跨后端恢复，但需验证序列化兼容 |
| 修改 SQL 查询逻辑 | 视情况而定 | 算子结构与状态 Schema 变化可能导致无法从 Savepoint 恢复 |

生产环境修改有状态作业前，应先触发 Savepoint 并做恢复演练。**State Processor API**（`flink-state-processor-api` 模块）提供离线读写 Savepoint / Checkpoint 的能力：可以读取校验状态、从批处理结果引导生成 Savepoint、修改状态 Schema 或修复异常状态后写出新 Savepoint，常用于状态迁移与初始化。具体类名与用法以官方文档为准。

## 七、状态大小治理

状态大小直接影响 Checkpoint 时长、恢复时间、内存/磁盘占用与作业稳定性：

1. **控制 key 基数**：使用稳定业务主键，避免把时间戳、随机数、UUID 作为 key 的一部分。
2. **设置 TTL**：去重、会话、临时累计类状态设置空闲过期时间；SQL 使用 `table.exec.state.ttl`。
3. **限制集合大小**：`ListState` / `MapState` 只保留最近 N 条或 TopN，写入时主动裁剪，不要无限 `add`。
4. **使用增量聚合**：窗口与累计统计优先用 `AggregateFunction` / `ReducingState` / `AggregatingState`，只保存累加器。
5. **及时清理定时器**：`onTimer` 中清理状态，新事件到达时删除旧定时器。
6. **控制广播状态规模**：规则集、维表缓存不宜过大，每个并行实例都会保存一份。
7. **选择合适的状态后端**：大状态选择 RocksDB 或 ForSt 并开启增量 Checkpoint；小状态使用 HashMap 获得更低延迟。
8. **监控与容量评估**：关注 Checkpoint 大小、Checkpoint 时长、状态恢复时间与 RocksDB 磁盘占用，结合第 12、13 章调优与监控。

## 八、动手实验

先启动本地环境：

```bash
cd docker
docker compose up -d
```

### 实验 1：SQL 流式聚合背后的状态

脚本：[01-streaming-aggregation.sql](../sql-labs/07-state/01-streaming-aggregation.sql)

```bash
docker compose exec -T jobmanager ./bin/sql-client.sh -f /opt/sql-labs/07-state/01-streaming-aggregation.sql
docker compose logs -f taskmanager | grep -E '\+I\[|\+U\[|\-U\['
```

脚本生成 20 条数据（每秒 20 条，`user_id` 为 2 位随机字符串）。流式聚合对每个 `user_id` 维护 `COUNT` 与 `SUM` 状态：首次出现输出 `+I[...]`，同一 key 再次出现时输出 `-U[...]` 撤回旧值、`+U[...]` 输出新值，类似：

```text
+I[ab, 1, 42.00]
+U[ab, 2, 95.50]
-U[ab, 1, 42.00]
```

实际 key 与金额随机，顺序可能交错。这个实验说明：**SQL 聚合不是无状态的，每个分组 key 都对应一份状态**。

### 实验 2：SQL 去重与 ROW_NUMBER 状态

脚本：[02-dedup-row-number.sql](../sql-labs/07-state/02-dedup-row-number.sql)

```bash
docker compose exec -T jobmanager ./bin/sql-client.sh -f /opt/sql-labs/07-state/02-dedup-row-number.sql
```

脚本以批模式运行，使用 `tableau` 模式直接输出：`datagen` 生成 15 条订单更新记录，同一 `order_id` 可能有多条不同 `update_time` 的记录；子查询按 `order_id` 分组、`update_time` 降序编号，外层过滤 `rn = 1`，得到每个订单最新记录。在流模式下，同样的 SQL 会变成有状态去重算子，每个 `order_id` 维护当前最新记录并输出 `+I/-U/+U`；状态随 key 基数增长，生产环境应设置 `table.exec.state.ttl`。

### 实验 3：SQL 状态 TTL

脚本：[03-state-ttl.sql](../sql-labs/07-state/03-state-ttl.sql)

```bash
docker compose exec -T jobmanager ./bin/sql-client.sh -f /opt/sql-labs/07-state/03-state-ttl.sql
docker compose logs -f taskmanager | grep -E '\+I\[|\+U\[|\-U\['
```

脚本设置 `SET 'table.exec.state.ttl' = '10 s';`，生成 15 条数据（每秒 10 条，总耗时约 1.5 秒）。由于运行时间短于 TTL，实验过程中状态通常不会过期，输出仍是正常的 `+I` 与更新流。若要观察过期效果，可在交互式 SQL Client 中把 TTL 调小（如 `1 s`）、降低生成速率或增大数据量，观察同一 `user_id` 在空闲超过 TTL 后重新从 `count=1` 开始累计。

### 实验 4：Java Keyed State（ValueState + ListState）

代码：[KeyedStateJob.java](../java-labs/src/main/java/com/flinkdocs/ch07/KeyedStateJob.java)，测试：[KeyedStateJobTest.java](../java-labs/src/test/java/com/flinkdocs/ch07/KeyedStateJobTest.java)

```bash
cd java-labs
mvn -q compile exec:exec -Dexec.mainClass=com.flinkdocs.ch07.KeyedStateJob
mvn -q test -Dtest=KeyedStateJobTest
```

预期输出（顺序可能略有不同）：

```text
keyed-state> user=alice count=1 total=0.00 recent=[view]
keyed-state> user=bob count=1 total=88.00 recent=[pay]
keyed-state> user=alice count=2 total=100.00 recent=[view, pay]
keyed-state> user=alice count=3 total=300.00 recent=[view, pay, pay]
```

`recentActions` 每次 `add` 后读出现有列表，超过 3 条时删除最旧元素再 `update`，把状态控制在常量级，这是“用户最近 N 次行为”的标准实现方式。

### 实验 5：Java State TTL 幂等去重

代码：[StateTtlJob.java](../java-labs/src/main/java/com/flinkdocs/ch07/StateTtlJob.java)，测试：[StateTtlJobTest.java](../java-labs/src/test/java/com/flinkdocs/ch07/StateTtlJobTest.java)

```bash
cd java-labs
mvn -q compile exec:exec -Dexec.mainClass=com.flinkdocs.ch07.StateTtlJob
mvn -q test -Dtest=StateTtlJobTest
```

预期输出：

```text
ttl-dedup> 接受: alice -> pay @ 1000
ttl-dedup> 接受: bob -> pay @ 3000
ttl-dedup> 接受: alice -> view @ 4000
```

`alice` 在 `ts=2000` 的 `pay` 事件与 `ts=1000` 的 key 相同（`alice:pay`），`ValueState<Boolean>` 已存在，因此被去重；另外两个 key 首次出现被接受。TTL 为 10 秒处理时间，测试数据在毫秒内处理完不会过期；若相同事件间隔超过 TTL，会被当作新事件再次接受，因此 TTL 去重适用于“时间窗口内幂等”。

### 实验 6：Java Broadcast State 动态规则告警

代码：[BroadcastStateJob.java](../java-labs/src/main/java/com/flinkdocs/ch07/BroadcastStateJob.java)

```bash
cd java-labs
mvn -q compile exec:exec -Dexec.mainClass=com.flinkdocs.ch07.BroadcastStateJob
```

预期输出（当规则流先于事件流到达时）：

```text
rule-alert> 告警: 用户 alice 的 pay 金额 500.00 超过阈值 300.00
rule-alert> 告警: 用户 carol 的 pay 金额 900.00 超过阈值 300.00
```

`bob` 的金额 200 未超过阈值 300，不输出告警；`withdraw` 阈值 5000 未被触发。

> 事件流与规则流是两条独立输入，Flink 不保证跨流全局顺序。如果事件先于规则到达，可能查不到阈值而漏掉告警。生产中应确保规则先加载（有界规则初始化、版本化规则或预热机制），并对规则更新做幂等处理。

### 提交到 Docker 集群

```bash
cd java-labs
mvn -q clean package -DskipTests
cd ../docker
docker compose exec jobmanager ./bin/flink run \
  -c com.flinkdocs.ch07.KeyedStateJob \
  /opt/flink/java-labs/target/flink-labs-1.0.0.jar
```

`StateTtlJob`、`BroadcastStateJob` 只需替换 `-c` 后的主类名即可。

## 九、最佳实践与进阶技巧

1. **状态命名稳定**：描述符名称上线后不要修改；DataStream 算子显式设置 `uid(...)`，为 Savepoint 恢复与升级留出空间。
2. **能用增量聚合就不用全量缓存**：`ReducingState`、`AggregatingState`、`AggregateFunction` 只保存累加器；`ListState` 只保存必要历史条目。
3. **为状态设置 TTL**：去重、会话、临时累计状态必须评估空闲过期策略；SQL 显式配置 `table.exec.state.ttl`。
4. **广播状态保持轻量**：广播规则集应远小于业务数据量；规则流写入要确定，避免依赖本地状态的随机逻辑。
5. **状态后端按规模选择**：可放入内存且追求低延迟选 `hashmap`；远超内存选 `rocksdb` 并开启增量 Checkpoint；存算分离场景评估 `forst`。
6. **序列化显式化并监控状态大小**：状态类型尽量使用 POJO、基础类型或 Avro，避免 Kryo 回退；变更结构前做 Savepoint 恢复演练；状态膨胀往往先表现为 Checkpoint 变慢、Checkpoint 大小持续增长。

## 十、常见坑与排查

| 现象 | 可能原因 | 排查与处理 |
| --- | --- | --- |
| 报 `Keyed state can only be used on a 'keyed stream'` | 在非 `keyBy` 的算子里访问 Keyed State | 先 `keyBy` 再使用 `KeyedProcessFunction` / 窗口算子，或改用 Operator State |
| 从 Savepoint 恢复失败，提示状态找不到或类型不匹配 | 修改了状态名称、状态类型、算子 UID 或序列化器 | 保持描述符名称与类型不变；恢复前演练；必要时用 State Processor API 迁移 |
| `open` 方法编译报错 | Flink 2.x 使用 `open(OpenContext)` 而不是 `open(Configuration)` | 引入 `org.apache.flink.api.common.functions.OpenContext` 并修改签名 |
| 状态持续膨胀、Checkpoint 越来越慢 | key 基数增长、未设 TTL、`ListState` 无限追加、窗口 `allowedLateness` 过大 | 设置 State TTL；限制集合大小；清理定时器；分析热点 key 与状态分布 |
| TTL 不生效 | 描述符未调用 `enableTimeToLive`；TTL 基于处理时间；状态仍在被频繁读写刷新 | 检查描述符配置；确认期望的是处理时间过期；评估 `UpdateType` 与清理策略 |
| `BroadcastState` 修改报错或告警偶尔漏报 | 在 `processElement` 中尝试修改广播状态；规则流晚于事件流到达 | 事件侧只读、写入放在 `processBroadcastElement`；增加规则预热机制并确认 put/remove 逻辑正确 |
| 切换 `state.backend.type` 后作业启动失败 | 缺少 RocksDB 依赖或 `forst` 所需的远程存储配置 | 确认镜像/依赖与状态后端匹配；`forst` 按官方文档配置远程存储 |
| SQL 聚合状态过大 | 未设置 `table.exec.state.ttl`，高基数 key 无限累计 | 设置合理的 TTL；考虑预聚合、过滤无效 key 或改用窗口聚合 |

## 十一、本章小结

- 状态是 Flink 有状态计算与容错的核心，按作用范围分为 Keyed State 与 Operator State；Keyed State 包含 `ValueState`、`ListState`、`MapState`、`ReducingState`、`AggregatingState`，只能用于 `keyBy` 之后的算子，按 key group 支持扩缩容重分配。
- Operator State 包含 `ListState`、`UnionListState`、`BroadcastState`，通过 `CheckpointedFunction` 或广播连接使用；Broadcast State 事件侧只读、广播侧可写，写入逻辑必须确定。
- State TTL 通过 `StateTtlConfig` 与 `descriptor.enableTimeToLive(...)` 配置；SQL 使用 `table.exec.state.ttl`。
- Flink 2.3 的 StateBackend 通过 `state.backend.type` 配置：`hashmap`、`rocksdb`、`forst`（存算分离，2.x 新增）。
- 状态序列化与 Schema Evolution 依赖稳定的算子 UID、状态名称、类型与序列化器；不兼容变更可用 State Processor API 迁移。
- 状态大小治理的核心是控制 key 基数、设置 TTL、限制集合大小、使用增量聚合与监控 Checkpoint 大小。

## 十二、自测题

1. **选择题**：下列关于 Keyed State 与 Operator State 的说法，错误的是？
   A. Keyed State 只能用于 `keyBy` 之后的算子
   B. `BroadcastState` 属于 Operator State，每个并行实例持有一份
   C. `ValueState` 可以脱离 `keyBy` 直接在 `RichMapFunction` 中使用
   D. Keyed State 扩缩容时按 key group 重新分配
2. **简答题**：State TTL 的 `UpdateType.OnCreateAndWrite` 与 `OnReadAndWrite` 有什么区别？`StateVisibility.NeverReturnExpired` 解决什么问题？
3. **简答题**：Flink 2.3 中 `hashmap`、`rocksdb`、`forst` 三种 StateBackend 分别适合什么场景？为什么 2.x 不再使用 `env.setStateBackend(...)`？
4. **操作题**：参考 `KeyedStateJob`，说明如何用 `ListState` 实现“每个用户最近 5 次行为”，并给出防止状态无限增长的关键思路。
5. **简答题**：为什么从 Savepoint 恢复前要保证状态名称、状态类型与算子 UID 不变？如果必须修改状态结构，可以借助什么工具？
6. **操作题**：在 SQL 作业中如何为流聚合设置 10 秒状态过期时间？如果要观察过期后重新计数，应如何调整实验参数？

<details>
<summary>参考答案</summary>

1. **C**。Keyed State 只能在 `keyBy` 之后的 keyed 算子中使用；`RichMapFunction` 不是 keyed 算子，不能直接访问 Keyed State。
2. `OnCreateAndWrite` 仅在创建和写入状态时刷新过期时间，读取不会延长生命周期；`OnReadAndWrite` 在读取和写入时都会刷新。`NeverReturnExpired` 保证即使过期状态尚未被物理清理，读取时也返回 `null` 而不是过期值。
3. `hashmap` 适合中小状态、追求低延迟；`rocksdb` 适合状态远超内存、需要增量 Checkpoint 的大状态；`forst` 是 Flink 2.x 新增的存算分离状态后端，适合云原生、超大规模状态与弹性扩缩容。Flink 2.x 将状态后端等统一为配置项（`Configuration` / `config.yaml` / SQL `SET`），通过 `state.backend.type` 指定。
4. 在 `open(OpenContext)` 中获取 `ListState<String>`；`processElement` 中先 `add` 新行为，再把 `get()` 的元素拷贝到 `ArrayList`，当 `size > 5` 时删除最旧元素（`remove(0)`），最后调用 `recentActions.update(kept)` 覆盖状态；可配合 State TTL 兜底清理长期不活跃用户的状态。
5. Checkpoint / Savepoint 按算子 UID、状态名称、状态类型与序列化器定位状态；任意一项变化都可能导致找不到旧状态或反序列化失败。必须修改时可用 State Processor API 离线读取旧 Savepoint、转换状态并写出新 Savepoint，或设计兼容的新状态并做双写迁移。
6. 在 SQL Client 中执行 `SET 'table.exec.state.ttl' = '10 s';` 后再提交聚合查询。若要观察过期效果，可在交互式会话中把 TTL 调小（如 `1 s`）、降低 `rows-per-second` 或增加 `number-of-rows`，让同一 key 两次出现间隔超过 TTL，即可看到计数从 1 重新开始。

</details>

## 十三、官方参考

- Flink 2.3 文档 · Stateful Stream Processing：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/datastream/fault-tolerance/state/>
- Flink 2.3 文档 · State Backends：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/datastream/fault-tolerance/state_backends/>
- Flink 2.3 文档 · State TTL：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/datastream/fault-tolerance/state_ttl/>
- Flink 2.3 文档 · Broadcast State：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/datastream/fault-tolerance/broadcast_state/>
- Flink 2.3 文档 · State Processor API：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/libs/state_processor_api/>
- Flink 2.3 文档 · Table 配置（`table.exec.state.ttl`）：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/table/config/>
