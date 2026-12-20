# 第 12 章 性能调优

> 所属阶段：阶段三 · 生产实战 ｜ 难度：⭐⭐⭐ ｜ 前置章节：[第 02 章 架构与核心概念](../02-architecture/README.md)、[第 07 章 状态管理](../07-state/README.md)、[第 08 章 Checkpoint、Savepoint 与 Exactly-Once](../08-checkpoint/README.md)

## 学习目标

学完本章，你将能够：

- 理解反压产生原理（网络缓冲、credit-based 流控），并通过 Web UI 定位瓶颈算子
- 读懂 `busyTimeMsPerSecond`、`idleTimeMsPerSecond` 等指标，区分“真忙”与“等待”
- 进行并行度与 Slot 规划，使并行度与 Kafka 分区、下游写入能力匹配
- 识别数据倾斜，并用两阶段聚合、加盐、拆分 distinct 等手段治理
- 掌握 MiniBatch、两阶段聚合、distinct 拆分的 SQL 配置与适用场景
- 掌握内存模型、GC、网络缓冲与 Checkpoint 的调优思路
- 使用 `EXPLAIN` 阅读 SQL 执行计划，并设计压测验证调优效果

## 本章导读

性能调优不是“把并行度调大”这么简单。一个作业变慢，可能是下游 Sink 写入慢导致反压、某个 key 数据量远大于其他 key 造成倾斜、状态访问过于频繁、JVM GC 停顿、网络缓冲不足，或者 Checkpoint 耗时过长拖累了整体吞吐。**先定位瓶颈，再针对性调整，最后用指标验证**，才是可复制的调优方法。

本章围绕一条主线：从 Web UI 的反压与繁忙度指标出发定位瓶颈，再分别讨论并行度与资源、数据倾斜、MiniBatch 与两阶段聚合、内存与 GC、网络缓冲、Checkpoint 调优，最后用 `EXPLAIN` 与压测闭环验证。

```mermaid
flowchart TD
    A["发现吞吐下降 / 延迟升高"] --> B["Web UI BackPressure 面板<br/>找出反压最高的算子"]
    B --> C["查看 busyTimeMsPerSecond / idleTimeMsPerSecond<br/>判断下游慢还是上游快"]
    C --> D{"瓶颈类型"}
    D -->|"单 key 热点"| E["数据倾斜治理<br/>两阶段聚合 / 加盐"]
    D -->|"状态访问频繁"| F["MiniBatch / 两阶段聚合"]
    D -->|"并行度或 Slot 不足"| G["并行度与资源规划"]
    D -->|"GC / 内存不足"| H["内存模型与状态后端调优"]
    D -->|"Checkpoint 慢或失败"| I["Checkpoint 调优"]
    E --> J["压测验证：吞吐 / 延迟 / 反压 / Checkpoint 耗时"]
    F --> J
    G --> J
    H --> J
    I --> J
```

## 核心概念

### 1. 调优的基本框架

性能调优围绕三个目标权衡：**吞吐**（每秒处理记录数）、**延迟**（数据从进入到输出的耗时）、**资源成本**（CPU、内存、网络、存储）。观察面包括：

| 观察面 | 关键信号 | 常用工具 |
| --- | --- | --- |
| 反压与繁忙度 | BackPressure、`busyTimeMsPerSecond`、`idleTimeMsPerSecond` | Web UI、Prometheus |
| 资源使用 | CPU、JVM 堆、GC、容器内存 | Web UI Metrics、GC 日志、Grafana |
| 状态与 Checkpoint | 状态大小、Checkpoint 耗时/大小/对齐时间 | Web UI Checkpoints、Prometheus |
| 外部系统 | Kafka 消费滞后、Sink 写入延迟与错误 | Kafka 工具、下游监控 |

调优流程：**定位瓶颈 → 提出假设 → 小步修改 → 压测验证 → 回归监控**。每次尽量只改变一个变量，并记录调优前后的指标。

### 2. 反压（Back Pressure）

Flink 的网络栈采用 **credit-based 流控**：下游的输入通道向上游声明自己还有多少可用缓冲（credit），上游只有在拿到 credit 时才能发送网络缓冲。下游处理变慢 → 接收缓冲被占满 → credit 耗尽 → 上游无法发送而阻塞 → 阻塞逐级向上游传播，最终表现为 Source 读取变慢，这就是反压。

```mermaid
flowchart LR
    Source["Source<br/>读取 Kafka"] --> Op1["算子 1<br/>map / filter"]
    Op1 --> Op2["算子 2<br/>keyBy + 聚合<br/>处理慢"]
    Op2 --> Sink["Sink<br/>写出慢"]
    Sink -.->|"接收缓冲写满，credit 耗尽"| Op2
    Op2 -.->|"反压向上游传播"| Op1
    Op1 -.-> Source
```

![反压：下游处理慢如何向上游传播（动图）](../assets/animations/backpressure.gif)

> **动图演示**：Sink 处理变慢 → Sink 前输入缓冲积压 → credit 耗尽、上游停止发送 → 反压逐级传播到 Source，Source 发送速率下降；数据不会丢失，但端到端延迟升高。

理解反压的三个要点：

1. **反压是一种保护机制**，说明下游处理速度跟不上上游，并不等同于故障；短时反压是正常的；
2. **持续反压且吞吐不达标**才需要优化，且根因通常在**反压算子或其下游**；
3. **不要盲目加大网络缓冲**：缓冲只能把数据暂存在内存里，延迟会变大，下游慢的问题仍然存在。

Web UI 中的定位方法：

- 作业详情 → **BackPressure** 面板：显示每个算子处于 BackPressured / Idle 的比例，从反压最高的算子开始往下游排查；
- 作业详情 → **Metrics**：`busyTimeMsPerSecond` 表示每 1000 毫秒中 Task 忙碌的毫秒数，持续接近或超过 900 说明该 Task 是瓶颈；`idleTimeMsPerSecond` 高说明在等数据或等下游；
- 若某个算子 `busyTimeMsPerSecond` 很高、下游不高，瓶颈在该算子本身（计算复杂、状态访问多、数据倾斜）；若上游反压高、下游 `busyTimeMsPerSecond` 也高，继续往下游找；若下游 `idleTimeMsPerSecond` 高但上游仍反压，检查 Sink 外部系统是否阻塞或存在数据倾斜。

### 3. 并行度与 Slot 规划

- **Slot** 是 TaskManager 的资源单元，本课程 TaskManager 配置为 4 个 Slot（`taskmanager.numberOfTaskSlots: 4`）；默认开启 Slot Sharing，同一作业的不同算子可以共享 Slot，因此一个作业的总 Slot 需求约等于其最大算子并行度；
- **Source 并行度**：Kafka Source 的并行度不宜超过主题分区数，例如 `orders-input` 有 3 个分区，Source 并行度最多 3 才能吃满；
- **Sink 并行度**：与下游分区数或写入能力匹配，并行度过高可能导致小文件、连接数过多或写入竞争；
- **算子链**：并行度相同且满足条件时，算子可链接到同一 Task 中，减少网络传输；`keyBy` 等会引入重分区（Hash），无法避免 Shuffle。

| 场景 | 建议 |
| --- | --- |
| 吞吐不足、各 Task 均匀繁忙 | 提高并行度并确保 Slot / TaskManager 资源充足 |
| 个别 Subtask 忙、其余空闲 | 优先治理数据倾斜，而不是整体加并行度 |
| Source 反压、下游忙 | 提升下游并行度或优化下游算子 |
| 并行度高于 Kafka 分区数 | Source 会有空闲子任务，按分区数设置即可 |

### 4. 数据倾斜与治理

**现象**：个别 Subtask 的 `busyTimeMsPerSecond` 很高、其余 Subtask 很空闲；整体吞吐上不去；Checkpoint 变慢；日志中可能看到某个 key 的记录数远高于其他 key。

**常见原因**：

- 热点 key：大客户、头部商品、热门设备；
- 异常 key：`NULL`、空字符串、测试账号；
- `COUNT(DISTINCT)` 等去重聚合：全局去重状态集中在少数 key；
- Join 倾斜：大表与小表按热点 key 关联。

![数据倾斜治理：加盐两阶段聚合（动图）](../assets/animations/salt-skew.gif)

> **动图演示**：上半部分展示未加盐时热点 key 全部涌向同一个 Subtask 导致负载失衡；下半部分展示给 key 追加盐（`A#0 ~ A#3`）后均匀打散到 4 个 Subtask 做局部求和，再由第二阶段去盐合并得到最终结果 `A → 1000`。

**治理手段**：

1. **过滤或隔离异常 key**：`NULL`、测试数据单独处理；
2. **两阶段聚合**：先本地预聚合，再全局聚合，减少 Shuffle 数据量与全局热点（SQL 优化器可自动完成）；
3. **加盐打散**：给热点 key 追加随机盐，先按 `key#salt` 局部聚合，再去掉盐做全局聚合；
4. **拆分 distinct 聚合**：`COUNT(DISTINCT)` 场景开启 `table.optimizer.distinct-agg.split.enabled`，把去重拆成两阶段；
5. **预聚合 / 局部 TopN**：在 Source 后先做局部聚合，再进入全局计算。

实验 [SkewedAggregationJob.java](../java-labs/src/main/java/com/flinkdocs/ch12/SkewedAggregationJob.java) 用加盐两阶段聚合治理“大客户”热点：

```java
public static DataStream<Tuple2<String, Double>> aggregateWithSalting(
        DataStream<UserEvent> events, int saltCount) {
    // 第一阶段：key = user#salt，在 10 秒事件时间窗口内局部求和，
    // 窗口触发时每个局部 key 只输出一条完整结果
    DataStream<Tuple2<String, Double>> partialSums = events
            .assignTimestampsAndWatermarks(WatermarkStrategy
                    .<UserEvent>forMonotonousTimestamps()
                    .withTimestampAssigner((event, ts) -> event.timestamp))
            .map(event -> Tuple2.of(
                    event.user + "#" + ThreadLocalRandom.current().nextInt(saltCount),
                    event.amount))
            .returns(Types.TUPLE(Types.STRING, Types.DOUBLE))
            .keyBy(tuple -> tuple.f0)
            .window(TumblingEventTimeWindows.of(Duration.ofSeconds(10)))
            .reduce((a, b) -> Tuple2.of(a.f0, a.f1 + b.f1));

    // 第二阶段：去掉盐，key = user，再次 reduce 得到全局结果
    return partialSums
            .map(tuple -> Tuple2.of(
                    tuple.f0.substring(0, tuple.f0.lastIndexOf('#')),
                    tuple.f1))
            .returns(Types.TUPLE(Types.STRING, Types.DOUBLE))
            .keyBy(tuple -> tuple.f0)
            .reduce((a, b) -> Tuple2.of(a.f0, a.f1 + b.f1));
}
```

```mermaid
flowchart LR
    In["UserEvent<br/>big-customer 热点"] --> Salt["map：user#salt<br/>随机盐 0~3"]
    Salt --> Local["keyBy(user#salt)<br/>窗口内局部 reduce"]
    Local --> Unsalt["map：去掉 salt<br/>恢复 user"]
    Unsalt --> Global["keyBy(user)<br/>全局 reduce"]
    Global --> Out["最终结果<br/>每个 key 取最后一条"]
```

> 注意 1：第一阶段不能直接用无窗口的 `keyBy + reduce` 再接入第二阶段，因为 `reduce` 是**增量输出**，每条输入都会输出当前累计值，第二阶段会把这些更新重复累加导致结果偏大。本实验用窗口保证每个局部 key 只输出一条完整结果。
>
> 注意 2：第二阶段的 `keyBy + reduce` 仍是增量输出，同一用户会看到多条更新，最终结果取每个 key 的最后一条即可（测试 `SkewedAggregationJobTest` 也是按此断言）。

### 5. MiniBatch 与两阶段聚合（SQL）

**MiniBatch** 在算子内部缓存一小批记录，达到条数上限或等待时间上限后再统一处理。它把多次状态访问合并为一次，减少状态后端读写与序列化开销，从而提升吞吐，代价是增加处理延迟（用吞吐换延迟）。

**两阶段聚合** 把聚合拆成 `LocalAggregate`（本地预聚合）与 `GlobalAggregate`（全局聚合）两个阶段：先在本地对部分数据预聚合，再按 key 重分区做全局聚合，显著减少 Shuffle 数据量并缓解热点 key。`COUNT(DISTINCT)` 场景可进一步开启 distinct 拆分，把去重拆成两阶段聚合。

实验脚本 [01-two-phase-agg-and-minibatch.sql](../sql-labs/12-performance/01-two-phase-agg-and-minibatch.sql) 中的核心配置：

```sql
SET 'execution.runtime-mode' = 'streaming';

-- 两阶段聚合：先本地预聚合，再全局聚合，缓解热点
SET 'table.optimizer.agg-phase-strategy' = 'TWO_PHASE';
-- MiniBatch：攒一小批再触发状态访问，用吞吐换延迟
SET 'table.exec.mini-batch.enabled' = 'true';
SET 'table.exec.mini-batch.allow-latency' = '2 s';
SET 'table.exec.mini-batch.size' = '5000';
-- 开启拆分 distinct 聚合
SET 'table.optimizer.distinct-agg.split.enabled' = 'true';
```

| 配置 | 作用 | 建议 |
| --- | --- | --- |
| `table.optimizer.agg-phase-strategy` | 聚合阶段策略：`ONE_PHASE` / `TWO_PHASE` / `AUTO` | 热点聚合场景使用 `TWO_PHASE` |
| `table.exec.mini-batch.enabled` | 是否开启 MiniBatch | 高吞吐聚合开启；低延迟场景谨慎 |
| `table.exec.mini-batch.allow-latency` | 攒批的最大等待时间 | 按延迟要求设置，如 `2 s` |
| `table.exec.mini-batch.size` | 每批最大记录数 | 可从 `5000` 起调，观察吞吐与延迟 |
| `table.optimizer.distinct-agg.split.enabled` | 是否拆分 `COUNT(DISTINCT)` 聚合 | 大基数去重、热点明显时开启 |

> MiniBatch 与两阶段聚合只改变执行方式，不改变聚合结果语义；但 MiniBatch 会引入额外延迟，对延迟敏感的场景应减小 `allow-latency` 或关闭。

### 6. 内存模型与 GC

TaskManager 的进程内存大致分为以下几块（Flink 2.x 的完整内存模型与配置项以官方文档为准）：

| 内存区域 | 主要用途 | 关注点 |
| --- | --- | --- |
| Task Heap | 用户代码对象、HashMap 状态后端 | 对象过多导致 GC 频繁甚至 OOM |
| Managed Memory | RocksDB 状态、批处理算子等 | 大状态、批作业需要足够空间 |
| Network | 网络缓冲（发送/接收缓冲池） | 反压、吞吐与延迟 |
| Metaspace | 类元数据 | 类加载泄漏 |
| Framework Heap / Off-heap | Flink 运行时自身 | 与用户代码隔离 |

GC 调优思路：

- **减少对象创建**：避免在 `map` / `process` 中产生大量短生命周期对象；可复用对象或使用更紧凑的数据结构；
- **控制状态规模**：堆内状态越大，GC 压力越大；大状态使用 RocksDB / ForSt，把状态放到 Managed Memory 或远端存储；
- **合理分配内存**：不要只调大 Task Heap 而挤占 Managed Memory 与 Network，否则可能引发频繁 GC 或容器被 OOM Kill；
- **用数据说话**：开启 GC 日志观察 Young GC / Full GC 频率与停顿时间，再决定是否调整堆大小或状态后端。

### 7. 网络缓冲

网络缓冲由 `taskmanager.memory.network.*` 系列配置控制（最小/最大/占比），缓冲等待时间由 `execution.buffer-timeout` 控制：

- 高吞吐场景可适当增大网络内存，减少因缓冲不足导致的频繁阻塞；
- 低延迟场景可减小 `execution.buffer-timeout`，让数据更快发出，但可能降低吞吐；
- **反压时不要只调大网络缓冲**：它只是把数据更多堆在内存中，增加延迟与内存压力，根因仍在慢的下游。

### 8. Checkpoint 调优

| 参数（SQL 配置 / 配置项） | 作用 | 调优思路 |
| --- | --- | --- |
| `execution.checkpointing.interval` | Checkpoint 触发间隔 | 太大则故障恢复回放多，太小则开销大；与业务容忍度、Kafka 事务超时联动 |
| `execution.checkpointing.timeout` | 单次 Checkpoint 超时时间 | 大状态或反压时适当增大，但需小于合理的失败判定窗口 |
| `execution.checkpointing.min-pause` | 两次 Checkpoint 的最小间隔 | 避免 Checkpoint 连续触发抢占资源 |
| `execution.checkpointing.max-concurrent-checkpoints` | 并发 Checkpoint 数 | 默认 1；状态大、单次耗时长时可评估提高，注意状态一致性语义 |
| `execution.checkpointing.unaligned.enabled` | 非对齐 Checkpoint | 反压严重时减少 Barrier 对齐等待，代价是状态中包含在途数据、状态变大 |
| 增量 Checkpoint | RocksDB 增量快照 | 大状态显著降低 Checkpoint 耗时与 IO（具体配置以官方文档为准） |
| `state.backend.type` | 状态后端：`hashmap` / `rocksdb` / `forst` | 小状态用 `hashmap`，大状态用 `rocksdb` / `forst` |

反压与 Checkpoint 会互相影响：反压导致 Barrier 对齐变慢 → Checkpoint 耗时变长甚至超时 → 对齐期间阻塞数据处理，进一步加剧反压。因此解决反压往往同时改善 Checkpoint；在反压短期无法消除时，可评估非对齐 Checkpoint 与增量 Checkpoint。

### 9. SQL 执行计划与 EXPLAIN

使用 `EXPLAIN PLAN FOR <query>` 可以查看优化后的执行计划，而不会真正提交作业。常见算子：

| 算子 | 含义 | 关注点 |
| --- | --- | --- |
| `TableSourceScan` / `TableSink` | 源表扫描与目标表写出 | 连接器并行度、分区匹配 |
| `Calc` | 投影与过滤（计算列、`WHERE`） | 过滤与计算下推是否生效 |
| `LocalAggregate` | 本地预聚合（两阶段聚合第一阶段） | 出现说明两阶段聚合生效 |
| `GlobalAggregate` | 全局聚合 | 热点 key、聚合状态大小 |
| `PartialFinalAggregate` | distinct 拆分相关的聚合 | 开启 distinct 拆分后出现（以实际计划为准） |
| `Exchange(distribution=[hash[...]])` | 按 key 重分区（Shuffle） | Shuffle 数据量、数据倾斜 |
| `Sink` | 输出 | 下游写入能力 |

阅读方法：从下往上（源表 → 计算 → 聚合 → 输出），重点看 Exchange 的分布方式与聚合是否拆成两阶段；调优前后各执行一次 `EXPLAIN PLAN FOR` 对比算子变化。计划文本可能随版本略有差异，以实际输出为准。

### 10. 压测方法

压测需要同时关注四类指标：**吞吐**（records/s）、**延迟**（端到端或算子级）、**反压**（BackPressure、`busyTimeMsPerSecond`）、**Checkpoint 耗时与大小**。

- 用 DataGen 的 `rows-per-second` 与 `number-of-rows` 构造稳定输入，或使用 Kafka 自带的压测工具、线上流量回放构造真实负载；
- 固定并行度与资源，每次只改变一个变量（并行度、MiniBatch 开关、`rows-per-second` 等），记录调优前后的四类指标；
- 逐步加压直到反压持续出现或延迟超过业务要求，以此评估容量上限；
- 压测环境与生产隔离，避免影响线上与下游系统。

## 原理深入

### 1. credit-based 流控与反压传播

Flink 网络栈中，每个上游 ResultPartition 有发送缓冲池，每个下游 InputChannel 有接收缓冲。下游向上游发送 credit 表示“还能接收多少 buffer”，上游每发送一个 buffer 消耗一个 credit，下游消费后再归还 credit。当下游处理慢时，接收缓冲无法及时释放，credit 耗尽，上游的发送操作被阻塞，反压沿着算子链一路传播到 Source。这种机制避免了数据被随意丢弃或无限堆积，但也意味着**反压本身只是症状，根因在下游**。

Checkpoint Barrier 与普通数据一起在网络中流动：反压时 Barrier 可能排队，导致对齐时间变长，Checkpoint 耗时增加；非对齐 Checkpoint 允许 Barrier 越过已缓冲的数据，避免等待对齐，从而在反压场景下保持 Checkpoint 稳定，但快照中需要保存更多在途数据。

### 2. MiniBatch 与两阶段聚合为什么有效

普通流式聚合每来一条记录就要访问一次状态（反序列化、更新、序列化），在高吞吐下状态访问成为主要开销。MiniBatch 把一批记录合并后处理，同一 key 的多条记录在一次状态访问中完成聚合，显著减少状态读写次数与序列化开销。

两阶段聚合把“本地预聚合”放在 Shuffle 之前：每个并行子任务先对本地数据做一次部分聚合，再按 key 重分区做全局聚合。这样 Shuffle 的数据量从“原始记录数”降为“局部聚合结果数”，全局聚合节点的热点也被摊薄。加盐两阶段聚合则进一步把热点 key 拆成多个 `key#salt` 先局部聚合，再合并结果，用额外一次 Shuffle 换取热点打散。

### 3. 内存、状态后端与 GC 的权衡

用户代码创建的对象位于 Task Heap，短生命周期对象过多会导致 Young GC 频繁；对象存活时间变长或堆空间不足会触发 Full GC，表现为处理停顿、吞吐抖动。HashMap 状态后端把状态对象放在堆内，状态越大 GC 压力越大；RocksDB / ForSt 把状态放到 Managed Memory 或远端存储，降低堆压力，但增加了序列化与访问开销。选型时要结合状态规模、访问模式、延迟要求与内存预算，而不是一味增大堆内存。

## 动手实验

以下命令默认在仓库 `docker/` 目录执行（Java 本地运行在 `java-labs/` 目录执行）。若尚未启动环境，先执行 `docker compose up -d --build`。

### 实验 1：SQL 两阶段聚合、MiniBatch 与 EXPLAIN

**目的**：查看开启两阶段聚合、MiniBatch 与 distinct 拆分后，SQL 优化器生成的执行计划。

```bash
cd docker
docker compose exec -T jobmanager ./bin/sql-client.sh -f /opt/sql-labs/12-performance/01-two-phase-agg-and-minibatch.sql
```

脚本：[01-two-phase-agg-and-minibatch.sql](../sql-labs/12-performance/01-two-phase-agg-and-minibatch.sql)。脚本设置流模式、两阶段聚合、MiniBatch（2 秒 / 5000 条）、拆分 distinct 聚合，定义 DataGen 源表 `orders`（100 条、每秒 100 条），最后执行 `EXPLAIN PLAN FOR` 查询每个品类的 UV 与 GMV。

预期结果：

- 因为只是 `EXPLAIN PLAN FOR`，不会提交实际作业，SQL Client 直接打印优化后的执行计划；
- 计划中可以看到 `LocalAggregate` 与 `GlobalAggregate`（两阶段聚合生效），以及 `Exchange(distribution=[hash[category]])` 等重分区算子；开启 distinct 拆分后还会出现与拆分相关的聚合算子（如 `PartialFinalAggregate`，具体算子与文本以实际输出为准）；
- 源表 `orders` 通过 `TableSourceScan` 出现在计划最底部。

**对比实验（交互式 SQL Client）**：

```bash
docker compose exec jobmanager ./bin/sql-client.sh
```

在交互式客户端中重新执行脚本里的 `SET` 与 `CREATE TABLE`、`EXPLAIN PLAN FOR`，然后尝试：

```sql
SET 'table.optimizer.agg-phase-strategy' = 'ONE_PHASE';
SET 'table.optimizer.distinct-agg.split.enabled' = 'false';
```

再次执行同一条 `EXPLAIN PLAN FOR`，对比计划变化：关闭两阶段聚合后不再出现 `LocalAggregate` 预聚合阶段（以实际输出为准），从而理解每个配置对执行计划的影响。

### 实验 2：Java 两阶段加盐聚合治理数据倾斜

**目的**：用“加盐局部聚合 → 去盐全局聚合”打散热点 key，并观察第二阶段 `reduce` 的增量输出特性。

代码：[SkewedAggregationJob.java](../java-labs/src/main/java/com/flinkdocs/ch12/SkewedAggregationJob.java)，事件类 [UserEvent.java](../java-labs/src/main/java/com/flinkdocs/common/UserEvent.java)。

```bash
cd java-labs
mvn -q compile exec:exec -Dexec.mainClass=com.flinkdocs.ch12.SkewedAggregationJob
```

输入数据：`big-customer` 有 4 笔金额 100、200、300、400，`small-customer` 有 1 笔金额 50；并行度 2，盐数量为 4。

预期结果：

- 第一阶段在 10 秒事件时间窗口内按 `user#salt` 局部聚合，窗口在有限输入结束时触发，每个局部 key 只输出一条部分和；
- 第二阶段按 `user` 做 `reduce`，是增量输出：每收到一个局部结果就更新一次，因此同一用户会输出多条更新；
- 由于随机盐与并行度 2，中间值与输出顺序不固定，但每个用户最后一条输出一定为 `(big-customer,1000.0)` 与 `(small-customer,50.0)`，示例（顺序可能不同）：

```text
salted-result> (big-customer,300.0)
salted-result> (big-customer,500.0)
salted-result> (small-customer,50.0)
salted-result> (big-customer,1000.0)
```

> 说明：中间结果取决于 4 条记录被随机分配到哪些盐值以及到达顺序；只要取该 key 最后一条输出，就是正确汇总 1000.0。

### 实验 3：运行单元测试

```bash
cd java-labs
mvn -q test -Dtest=SkewedAggregationJobTest
```

测试类：[SkewedAggregationJobTest.java](../java-labs/src/test/java/com/flinkdocs/ch12/SkewedAggregationJobTest.java)。预期 `BUILD SUCCESS`：测试断言输出至少 2 条，`big-customer` 最后一条为 1000.0，`small-customer` 最后一条为 50.0。

### 实验 4：在 Web UI 观察反压与 Checkpoint（可选，需 Kafka）

**目的**：提交一个持续运行的有状态作业，在 Web UI 中观察 BackPressure、`busyTimeMsPerSecond` 与 Checkpoint 指标。

```bash
cd java-labs
mvn -q clean package -DskipTests

cd ../docker
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:29092 \
  --create --if-not-exists --topic user-events --partitions 3 --replication-factor 1
docker compose exec jobmanager ./bin/flink run -c com.flinkdocs.ch08.CheckpointDemoJob \
  /opt/flink/java-labs/target/flink-labs-1.0.0.jar kafka:29092 file:///opt/flink/checkpoints
```

作业代码见 [CheckpointDemoJob.java](../java-labs/src/main/java/com/flinkdocs/ch08/CheckpointDemoJob.java)（读取 `user-events`，按用户累计金额，5 秒 Checkpoint）。向 `user-events` 生产若干消息保持流量：

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:29092 --topic user-events
# 输入示例：alice,100 / bob,50 / alice,200
```

在 Web UI（<http://localhost:8081>）进入作业详情：

1. **BackPressure**：查看每个算子的 BackPressured / Idle 比例；
2. **Metrics**：搜索 `busyTimeMsPerSecond` 与 `idleTimeMsPerSecond`，观察各 Subtask 是否均衡；
3. **Checkpoints**：查看最近一次 Checkpoint 的耗时、大小与对齐时间。

> 本实验数据量很小，反压不会明显；重点是熟悉面板位置与指标含义。若想观察明显反压，可在交互式 SQL Client 中提高 DataGen 的 `rows-per-second`，或构造下游较慢的场景（如高频率写入 `print`），再观察 BackPressure 面板。

## 最佳实践 / 进阶技巧

- **先定位再调优**：从 BackPressure 与 `busyTimeMsPerSecond` 入手，先找到瓶颈算子，再决定是加并行度、治倾斜还是调状态/内存；不要一上来就全局调大并行度。
- **反压先查下游**：Sink 写入慢、外部系统限流、下游算子计算复杂是最常见根因；反压严重时盲目增大网络缓冲或并行度往往无效。
- **并行度与分区对齐**：Source 并行度不超过 Kafka 分区数；Sink 并行度与下游写入能力匹配；避免过度并行导致调度开销与小文件。
- **倾斜先采样再治理**：先确认热点 key 的分布，再选择过滤异常 key、加盐、两阶段聚合或 distinct 拆分；加盐数量要适中，过小仍倾斜、过大增加 Shuffle 与状态开销。
- **用 EXPLAIN 验证 SQL 优化**：开启两阶段聚合、MiniBatch、distinct 拆分后，用 `EXPLAIN PLAN FOR` 确认计划确实发生变化，而不是只改了配置。
- **MiniBatch 权衡延迟**：高吞吐聚合收益明显；低延迟链路减小 `allow-latency` 或关闭。
- **大状态治理优先**：缩短窗口与 `within`、设置 State TTL、使用 RocksDB / ForSt 与增量 Checkpoint，避免状态无限增长。
- **内存整体规划**：为 Managed Memory 与 Network 留出空间，结合 GC 日志与容器监控调优，避免只看 Task Heap。
- **Checkpoint 与 Exactly-Once 联动**：Checkpoint 间隔要小于 Kafka 事务超时（第 10 章），反压严重时评估非对齐 Checkpoint；压测时固定输入速率与资源，记录吞吐、延迟、反压、Checkpoint 耗时四类指标。

## 常见坑与排查

| 现象 | 原因与处理 |
| --- | --- |
| 看到反压就直接加并行度 | 先定位瓶颈；若根因是下游外部系统慢或热点 key，加并行度可能无效甚至加重下游压力 |
| CPU 使用率不高但吞吐上不去 | CPU 低不代表不忙，可能在等外部 IO、锁或 GC；结合 `busyTimeMsPerSecond`、`idleTimeMsPerSecond` 与 BackPressure 面板判断 |
| 个别 Subtask 忙、其余空闲 | 数据倾斜；检查热点 key，采用两阶段聚合、加盐、过滤异常 key 或拆分 distinct |
| 加盐后结果出现多条或看起来“不完整” | `keyBy + reduce` 是增量输出，需要取每个 key 最后一条，或配合窗口/定时器在合适时机输出最终结果 |
| 开启 MiniBatch 后延迟明显升高 | `allow-latency` 是攒批等待时间；低延迟场景减小该值或关闭 MiniBatch |
| 设置了两阶段聚合但计划里没有 `LocalAggregate` | 检查 `table.optimizer.agg-phase-strategy` 是否为 `TWO_PHASE`，并用 `EXPLAIN PLAN FOR` 确认；部分查询形态可能不适用两阶段聚合 |
| `COUNT(DISTINCT)` 热点没有缓解 | 开启 `table.optimizer.distinct-agg.split.enabled`，必要时结合两阶段聚合；拆分桶数等细节以官方文档为准 |
| 大状态作业频繁 Full GC 或 OOM | 状态放在堆内导致 GC 压力大；改用 RocksDB / ForSt、设置 State TTL、缩短窗口，并合理分配 Managed Memory 与 Task Heap |
| Checkpoint 耗时变长或频繁超时 | 检查反压、状态大小、对齐时间与存储性能；可评估非对齐 Checkpoint、增量 Checkpoint，并调整 `interval` / `timeout` / `min-pause` |
| 调大网络缓冲后延迟升高 | 缓冲增大会增加排队延迟；反压根因在下游，应先优化下游，低延迟场景可减小 `execution.buffer-timeout` |
| `EXPLAIN` 计划与运行表现不一致 | `EXPLAIN` 只展示优化后的逻辑/物理计划，不包含运行时并行度、资源与数据分布；需结合 Web UI 实际指标分析 |

## 本章小结

- 性能调优的闭环是“定位瓶颈 → 提出假设 → 小步修改 → 压测验证 → 回归监控”，关注吞吐、延迟、资源成本，观察反压、资源、状态/Checkpoint 与外部系统四类信号。
- 反压由 credit-based 流控产生，是下游处理慢的信号；通过 Web UI 的 BackPressure 面板与 `busyTimeMsPerSecond` / `idleTimeMsPerSecond` 从反压算子往下游定位根因，不要盲目加大网络缓冲。
- 并行度要与 Kafka 分区数、Slot 资源、下游写入能力匹配；个别 Subtask 忙而其余空闲时优先治理数据倾斜。
- 数据倾斜治理包括过滤异常 key、两阶段聚合、加盐打散、拆分 distinct 聚合；`keyBy + reduce` 是增量输出，最终结果取每个 key 的最后一条。
- SQL 侧可用 `table.optimizer.agg-phase-strategy=TWO_PHASE`、`table.exec.mini-batch.*`、`table.optimizer.distinct-agg.split.enabled` 优化聚合；MiniBatch 用吞吐换延迟，两阶段聚合减少 Shuffle 与热点。
- 内存调优要整体规划 Task Heap、Managed Memory、Network 与状态后端，结合 GC 日志与大状态治理；Checkpoint 调优需综合 interval、timeout、并发、增量、非对齐与状态后端，并与反压联动。
- `EXPLAIN PLAN FOR` 可验证两阶段聚合等优化是否生效；压测时固定变量、逐步加压，记录吞吐、延迟、反压与 Checkpoint 耗时。

## 自测题

1. **选择题**：表示 Task 每 1000 毫秒中忙碌毫秒数的指标是？
   A. `numRecordsInPerSecond`　B. `busyTimeMsPerSecond`　C. `lastCheckpointDuration`　D. `idleTimeMsPerSecond`

2. **简答题**：简述反压的产生原理，以及在 Web UI 中定位反压瓶颈的步骤。

3. **简答题**：两阶段加盐聚合如何治理数据倾斜？为什么 `SkewedAggregationJob` 会输出多条 `big-customer` 记录，最终结果如何获取？

4. **简答题**：反压与 Checkpoint 之间有什么相互影响？可以采取哪些 Checkpoint 调优手段？

5. **操作题**：写出在 SQL Client 中查看 `SELECT category, COUNT(DISTINCT user_id), SUM(amount) FROM orders GROUP BY category` 执行计划的语句，并说明如何判断两阶段聚合是否生效。

<details>
<summary>参考答案</summary>

1. **B**。`busyTimeMsPerSecond` 表示每 1000 毫秒中 Task 忙碌的毫秒数，持续接近或超过 900 需要关注；`idleTimeMsPerSecond` 表示空闲毫秒数。
2. 下游处理慢 → 接收缓冲占满 → credit 耗尽 → 上游无法发送 buffer 而阻塞 → 反压沿算子链向上游传播到 Source。定位步骤：在 Web UI 作业详情打开 BackPressure 面板，找到反压最高的算子；结合 Metrics 中的 `busyTimeMsPerSecond` / `idleTimeMsPerSecond` 判断该算子是真忙还是在等下游；从反压算子继续往下游排查，同时检查是否存在数据倾斜或外部系统阻塞。
3. 给热点 key 追加随机盐（如 `big-customer#0` ~ `big-customer#3`），先按 `user#salt` 做局部聚合（本实验用窗口聚合保证每个局部 key 只输出一条完整结果），把热点打散到多个 Subtask；再去掉盐恢复 `user`，按 `user` 做全局 `reduce` 得到最终汇总。第二阶段输出多条是因为 `keyBy + reduce` 是增量输出，每收到一个局部结果都会输出当前累计值；最终结果取每个 key 的最后一条（`big-customer` 为 1000.0，`small-customer` 为 50.0）。
4. 反压会导致 Checkpoint Barrier 在数据流中排队、对齐时间变长，Checkpoint 耗时增加甚至超时；Checkpoint 对齐期间可能阻塞数据处理，进一步加剧反压。调优手段：合理设置 `execution.checkpointing.interval` / `timeout` / `min-pause` / `max-concurrent-checkpoints`；反压严重时评估 `execution.checkpointing.unaligned.enabled`；大状态使用 RocksDB / ForSt 与增量 Checkpoint；根本解决仍是消除反压。
5. 语句：

```sql
EXPLAIN PLAN FOR
SELECT category, COUNT(DISTINCT user_id) AS uv, SUM(amount) AS gmv
FROM orders
GROUP BY category;
```

在设置 `table.optimizer.agg-phase-strategy = 'TWO_PHASE'` 后，若执行计划中出现 `LocalAggregate` 与 `GlobalAggregate` 两个聚合阶段（以及按 `category` 的 `Exchange(distribution=[hash[category]])`），说明两阶段聚合生效；可与 `ONE_PHASE` 的计划对比确认（具体计划文本以实际输出为准）。

</details>

## 官方参考

- Flink 2.3 文档 · 反压监控：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/ops/monitoring/back_pressure/>
- Flink 2.3 文档 · 内存调优：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/deployment/memory/mem_tuning/>
- Flink 2.3 文档 · 大状态调优：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/ops/state/large_state_tuning/>
- Flink 2.3 文档 · SQL `EXPLAIN`：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/table/sql/explain/>
- Flink 2.3 文档 · SQL 配置：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/table/config/>
- Flink 2.3 文档 · 配置参考：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/deployment/config/>
