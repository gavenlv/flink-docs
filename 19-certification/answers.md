# 模拟试卷答案与解析

> 对应试卷：[模拟试卷（mock-exam.md）](mock-exam.md) ｜ 所属章节：[第 19 章 认证与自测](README.md)
>
> 满分：**100 分** ｜ 通过线：**80 分**

## 自评方法

1. 先独立完成 [mock-exam.md](mock-exam.md)，再对照本文件评分。
2. 客观题（第 1~25 题）按标准答案计分；多项选择题全部选对得 3 分，漏选且无错选得 1 分，错选或多选得 0 分。
3. 简答题、场景设计题、实验题按评分要点分步给分，答出要点即可，不要求逐字一致。
4. 将各题型得分填入下表，总分 ≥ 80 分视为笔试通过；错题请回到“对应章节”复习并重做实验。

| 题型 | 题号 | 满分 | 你的得分 |
| --- | --- | --- | --- |
| 单项选择题 | 第 1~15 题 | 30 | 　 |
| 多项选择题 | 第 16~20 题 | 15 | 　 |
| 判断题 | 第 21~25 题 | 10 | 　 |
| 简答题 | 第 26~28 题 | 15 | 　 |
| 场景设计题 | 第 29~30 题 | 20 | 　 |
| 实验题 | 第 31 题 | 10 | 　 |
| **合计** | **31 题** | **100** | 　 |

---

## 一、单项选择题（第 1~15 题，每题 2 分，共 30 分）

| 题号 | 答案 | 解析 | 对应章节 |
| --- | --- | --- | --- |
| 1 | **B** | Flink 支持流批一体，核心能力是事件时间语义、状态管理与 Exactly-Once 容错；状态由 TaskManager 管理，支持事件时间而非只有处理时间。 | [第 01 章](../01-overview/README.md) |
| 2 | **C** | 默认 Slot Sharing Group 下同一作业的不同算子 subtask 可共享 slot，作业所需 slot 数等于作业内最大并行度（4）。集群共 2 × 4 = 8 个 slot，足够。 | [第 02 章](../02-architecture/README.md) |
| 3 | **B** | `keyBy` 按 key 的哈希分区（Hash），保证相同 key 进入同一个 subtask；Forward 是同并行度的一对一交换。 | [第 02 章](../02-architecture/README.md)、[第 04 章](../04-datastream-basics/README.md) |
| 4 | **B** | 流模式聚合结果会随输入更新，changelog 包含 `+I`（插入）、`-U`（更新前）、`+U`（更新后）、`-D`（删除）。 | [第 05 章](../05-sql-basics/README.md) |
| 5 | **B** | Watermark = 已观察到的最大事件时间 − 乱序容忍度 = `10:00:10 - 5s = 10:00:05`，且 Watermark 单调不减。 | [第 06 章](../06-time-watermark/README.md) |
| 6 | **A** | HashMap 状态存 JVM 堆内存、全量 Checkpoint；RocksDB 状态存本地磁盘、支持增量 Checkpoint；ForSt 是 2.x 存算分离状态后端，流批均可用；SQL 中可通过 `SET 'state.backend.type'` 设置。 | [第 07 章](../07-state/README.md) |
| 7 | **C** | Checkpoint 自动周期性触发、用于故障恢复；Savepoint 由用户触发、格式稳定，支持升级、扩缩容与迁移。Checkpoint 仅在配置外部化保留（如 `RETAIN_ON_CANCELLATION`）时才在取消后保留。 | [第 08 章](../08-checkpoint/README.md) |
| 8 | **B** | Unaligned Checkpoint 允许 barrier 越过尚未处理的数据（in-flight 数据随快照持久化），在反压场景下显著缩短 Checkpoint 时间，代价是状态变大。 | [第 08 章](../08-checkpoint/README.md) |
| 9 | **C** | Temporal Join（`FOR SYSTEM_TIME AS OF`）按事件时间关联版本表，取订单事件时间对应的维表版本；Regular Join 无版本语义，Interval Join 是双流时间区间连接，Lookup Join 用于点查外部维表。 | [第 09 章](../09-table-api/README.md) |
| 10 | **A** | Kafka Sink 的 Exactly-Once 依赖 Checkpoint 完成两阶段提交；事务超时需不超过 Broker 的 `transaction.max.timeout.ms`（默认 900000），因此常设置 `properties.transaction.timeout.ms = '900000'`。 | [第 10 章](../10-connectors/README.md) |
| 11 | **B** | `followedBy()` 表示非严格连续（允许中间出现不匹配事件）；`next()` 表示严格连续；`within()` 限定模式匹配的时间跨度。 | [第 11 章](../11-cep/README.md) |
| 12 | **B** | MiniBatch 在算子内部缓存一小批数据后再处理，减少状态访问与序列化开销，用延迟换吞吐，不会把流作业变成批作业。 | [第 12 章](../12-performance/README.md) |
| 13 | **B** | Flink 2.x 已移除 Per-Job 模式，只保留 Session 与 Application 模式；Application 模式下 `main()` 在集群上执行，每个应用独占集群。 | [第 14 章](../14-deployment/README.md) |
| 14 | **B** | 凭证应通过安全配置与密钥管理注入，连接器设置 `properties.security.protocol`、SASL 机制等参数；禁止明文写入代码、仓库或日志。 | [第 15 章](../15-security/README.md) |
| 15 | **A** | 信用制流控中下游按可用缓冲向上游发放 Credit，上游只在 Credit 范围内发送数据，避免下游被压垮；它不是 Checkpoint Barrier 的替代品。 | [第 17 章](../17-internals/README.md) |

## 二、多项选择题（第 16~20 题，每题 3 分，共 15 分）

> 评分规则：全部选对得 3 分；漏选且无错选得 1 分；错选或多选得 0 分。

| 题号 | 答案 | 解析 | 对应章节 |
| --- | --- | --- | --- |
| 16 | **ABCD** | 容器内用 `kafka:29092`、宿主机用 `localhost:9092`；每个 TaskManager 提供 `numberOfTaskSlots: 4` 个 Slot；Web UI 默认 8081。`print` 输出写在 TaskManager 日志中，E 错误。 | [第 02 章](../02-architecture/README.md)、[第 03 章](../03-quickstart/README.md) |
| 17 | **ABCD** | Watermark 刻画事件时间进度并驱动事件时间窗口触发；`withIdleness` 处理空闲分区；Allowed Lateness 允许窗口触发后继续接收迟到数据并再次触发。事件时间窗口不由系统时钟决定，E 错误。 | [第 06 章](../06-time-watermark/README.md) |
| 18 | **ABCD** | Keyed State 依赖 keyBy；Operator State 与 key 无关；Broadcast State 每个并行实例各持一份完整规则；State TTL 控制过期。StateBackend 是作业级配置，不能在运行中通过 SQL `SET` 热切换，E 错误。 | [第 07 章](../07-state/README.md) |
| 19 | **ABCD** | Regular Join 保留两侧状态；Interval Join 依赖事件时间与时间区间；Lookup Join 点查外部维表；`ROW_NUMBER` 取 `rn = 1` 可去重取最新。流模式全局 `ORDER BY` / 任意 `LIMIT` 需要维护全局有序状态，E 错误。 | [第 09 章](../09-table-api/README.md) |
| 20 | **ABCD** | 繁忙度、Checkpoint 耗时与大小、算子吞吐、Grafana 面板均与实验环境一致。Checkpoint 成功不代表没有反压，反压会先体现在繁忙度 / 反压指标上，E 错误。 | [第 13 章](../13-observability/README.md)、[第 18 章](../18-production-practice/README.md) |

## 三、判断题（第 21~25 题，每题 2 分，共 10 分）

| 题号 | 答案 | 解析 | 对应章节 |
| --- | --- | --- | --- |
| 21 | **正确** | 动态表随输入持续变化，连续查询持续产生结果流，体现流表二元性。 | [第 05 章](../05-sql-basics/README.md) |
| 22 | **正确** | Kafka Sink 的 Exactly-Once 通过两阶段提交实现：Checkpoint 期间预提交事务，Checkpoint 完成时正式提交，失败则回滚。 | [第 08 章](../08-checkpoint/README.md)、[第 10 章](../10-connectors/README.md) |
| 23 | **错误** | `backPressuredTimeMsPerSecond` 高表示该算子被下游拖慢，并非自身处理能力不足；真正的瓶颈通常是下游 `busyTimeMsPerSecond` 高且反压低的算子。 | [第 16 章](../16-troubleshooting/README.md)、[第 12 章](../12-performance/README.md) |
| 24 | **正确** | 两阶段聚合先本地预聚合（LocalAggregate）再全局聚合（GlobalAggregate），可缓解 `COUNT(DISTINCT)` 等场景的热点；SQL 中可配合 `table.optimizer.agg-phase-strategy = 'TWO_PHASE'` 与 `table.optimizer.distinct-agg.split.enabled = 'true'`。 | [第 12 章](../12-performance/README.md) |
| 25 | **错误** | ODS 存放贴源原始数据，DWD 存放明细数据，DWS 存放汇总指标，ADS 存放面向应用的结果数据。 | [第 18 章](../18-production-practice/README.md) |

---

## 四、简答题参考答案与评分要点（第 26~28 题，每题 5 分，共 15 分）

### 第 26 题（第 06 章，5 分）

**参考答案**

1. **时间戳与 Watermark 生成**：从数据中提取事件时间（DataStream 用 `withTimestampAssigner`，SQL 用 `WATERMARK FOR ... AS ...`），按乱序容忍度生成 Watermark（已观察到的最大事件时间 − 乱序容忍度），Watermark 单调不减；可用 `withIdleness` 标记空闲分区，避免拖住整体进度。
2. **窗口分配**：每条数据按 key 与事件时间被分配到对应窗口，写入窗口状态；增量聚合只保存累加器，全量聚合保存窗口内元素。
3. **窗口触发**：当 Watermark 越过窗口结束时间（`window_end`）时，窗口触发计算并输出结果，随后清理窗口状态。
4. **迟到数据处理**：窗口触发后到达的数据默认被丢弃；设置 Allowed Lateness 后，在 `window_end + allowed lateness` 之前到达的迟到数据仍会被接收并再次触发窗口计算（产生更新），超出部分可通过侧输出收集。
5. **语义**：事件时间窗口结果确定、可重放，不依赖系统时钟；处理时间窗口则由系统时钟决定，结果不确定。

**评分要点（每点 1 分，共 5 分）**

- 答出事件时间提取与 Watermark 生成方式（含乱序容忍）。
- 答出数据按 key / 时间分配到窗口并写入状态。
- 答出窗口在 Watermark 越过 `window_end` 时触发。
- 答出迟到数据默认丢弃、Allowed Lateness 允许再次触发（可提侧输出）。
- 答出事件时间与处理时间的差异或结果可重放性。

### 第 27 题（第 08 章，5 分）

**参考答案**

1. **触发**：JobManager 中的 CheckpointCoordinator 按 `execution.checkpointing.interval` 周期性触发 Checkpoint，向所有 Source 下发 Barrier。
2. **注入 Barrier**：Source 记录当前消费偏移量，并把 Barrier 注入数据流，Barrier 随数据向下游传播。
3. **对齐与快照**：算子收到所有输入通道的 Barrier 后完成对齐（暂存后到 Barrier 的数据），对本地状态做快照并异步上传到持久存储（如 filesystem / 对象存储），完成后向 JobManager 确认。
4. **完成与恢复**：所有算子确认后 Checkpoint 完成并记录元数据；故障时从最近完成的 Checkpoint 恢复状态与源偏移，重放后续数据，保证状态一致。
5. **端到端 Exactly-Once**：可重放 Source（从 Checkpoint 偏移继续消费）+ Checkpoint 保证状态一致 + Sink 两阶段提交（Checkpoint 期间预提交事务，Checkpoint 完成时正式提交，失败回滚），使每条数据对结果的影响恰好一次。

**评分要点（每点 1 分，共 5 分）**

- 答出 CheckpointCoordinator 周期性触发并向 Source 注入 Barrier。
- 答出 Barrier 随数据流传播、算子对齐后做状态快照。
- 答出异步快照上传持久存储、完成后确认与记录元数据。
- 答出故障时从最近完成的 Checkpoint 恢复状态与偏移。
- 答出端到端 Exactly-Once 依赖可重放 Source 与 Sink 两阶段提交（预提交 / 提交）。

### 第 28 题（第 12 章，5 分）

**参考答案（任答 5 点即可）**

1. **定位瓶颈**：通过 Web UI / Prometheus 查看 `busyTimeMsPerSecond`、`backPressuredTimeMsPerSecond`、`numRecordsInPerSecond` / `numRecordsOutPerSecond` 与 Kafka lag，从 Source 向下游找到 `busyTime` 高且反压低的算子。
2. **扩容**：提高算子并行度（Kafka Source 并行度不超过主题分区数）、增加 TaskManager / Slot、调整堆内存与网络缓冲，缓解整体吞吐不足。
3. **治理数据倾斜**：开启两阶段聚合（`table.optimizer.agg-phase-strategy = 'TWO_PHASE'`）、拆分 distinct 聚合（`table.optimizer.distinct-agg.split.enabled = 'true'`），或参考 `ch12.SkewedAggregationJob` 加盐两阶段聚合，必要时拆分热点 key。
4. **降低状态访问与状态规模**：开启 MiniBatch（`table.exec.mini-batch.enabled`、`allow-latency`、`size`）、设置 `table.exec.state.ttl`、避免大 key 与 Regular Join 状态膨胀、优先 Lookup Join、评估窗口长度与滑动步长。
5. **Checkpoint 与执行计划优化**：用 `EXPLAIN PLAN FOR` 查看执行计划；适当增大 Checkpoint 间隔 / 超时、开启增量或 Unaligned Checkpoint；把过滤下推到 Source；优化 Sink（批量、分区数、外部系统吞吐）；必要时切换 RocksDB / ForSt 并调整托管内存。

**评分要点（每答出 1 种有效手段得 1 分，最多 5 分）**

- 指标 / 日志定位瓶颈。
- 扩容（并行度、Slot、资源）。
- 倾斜治理（两阶段聚合 / 加盐 / MiniBatch）。
- 状态与 TTL 治理。
- Checkpoint、执行计划、Sink / Source 侧优化。

---

## 五、场景设计题参考答案与评分要点（第 29~30 题，每题 10 分，共 20 分）

### 第 29 题（第 18 章，10 分）

**参考答案**

**（1）分层与数据流（3 分）**

- **ODS（1 分）**：Kafka 主题 `ods_orders` 保存原始订单 JSON，作为贴源层，可重放、可回溯。
- **DWD（1 分）**：对 `ods_orders` 做清洗过滤（`status = 'PAID'`、`amount > 0`、`user_id IS NOT NULL`），形成统一口径的订单明细 `dwd_orders`；生产环境可物化到 Paimon / Iceberg 主键表。
- **DWS + ADS（1 分）**：DWS 用 10 秒滚动窗口按 `category` 聚合 `order_cnt` 与 `gmv`；ADS 把结果写入 Kafka 结果主题（如 `ads_category_gmv`）供大屏 / OLAP 消费，也可同步到数据湖。

**（2）关键 Flink SQL 要点（4 分）**

- **Kafka 源表（1 分）**：`connector = 'kafka'`、`topic = 'ods_orders'`、`properties.bootstrap.servers = 'kafka:29092'`、`properties.group.id`、`scan.startup.mode`、`format = 'json'`；将 `order_time` 声明为 STRING 并用计算列 `event_time AS TO_TIMESTAMP(order_time, 'yyyy-MM-dd HH:mm:ss')` 转换，再声明 `WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND`。
- **DWD 过滤（1 分）**：`WHERE status = 'PAID' AND amount > 0 AND user_id IS NOT NULL`（可定义为临时视图或写入 DWD 表）。
- **窗口聚合（1 分）**：`FROM TABLE(TUMBLE(TABLE dwd_orders, DESCRIPTOR(event_time), INTERVAL '10' SECOND)) GROUP BY window_start, window_end, category`，计算 `COUNT(*) AS order_cnt`、`SUM(amount) AS gmv`。
- **Kafka Sink（1 分）**：`connector = 'kafka'`、`sink.delivery-guarantee = 'exactly-once'`、`sink.transactional-id-prefix`、`properties.transaction.timeout.ms = '900000'`（与 Broker 默认 `transaction.max.timeout.ms` 对齐），并开启 Checkpoint。

**（3）Exactly-Once 与 Savepoint 运维方案（2 分）**

- **Exactly-Once（1 分）**：开启 Checkpoint（如 5s 或 10s，`EXACTLY_ONCE`）；Kafka Source 偏移量随 Checkpoint 保存；Kafka Sink 通过两阶段提交在 Checkpoint 完成时提交事务，失败回滚；事务超时不超过 Broker 上限。
- **Savepoint（1 分）**：变更前执行 `./bin/flink stop --savepointPath file:///opt/flink/savepoints <job-id>`；Java 作业用 `flink run -s <path> -c <主类> <jar>` 恢复，SQL 作业在新会话 `SET 'execution.savepoint.path' = 'file:///...';` 后执行相同 `INSERT`；恢复后校验状态与输出，再调整并行度实现扩缩容。

**（4）监控指标与告警（1 分）**

- `flink_jobmanager_job_lastCheckpointDuration`（Checkpoint 耗时）、`flink_jobmanager_job_lastCheckpointSize`（Checkpoint 大小）、`flink_taskmanager_job_task_operator_numRecordsInPerSecond` / `numRecordsOutPerSecond`（算子吞吐）、`flink_taskmanager_job_task_busyTimeMsPerSecond`（繁忙度）、`flink_taskmanager_Status_JVM_Memory_Heap_Used`（堆内存）、`flink_jobmanager_numRegisteredTaskManagers` / `numRunningJobs`（集群与作业状态）。
- 告警思路：Checkpoint 耗时超过阈值（如 30s）持续 5 分钟；繁忙度 > 900 持续 10 分钟；TM 数量 < 1 或运行作业数为 0；吞吐跌零或 Kafka lag 持续增长。

**评分要点**

- 分层描述完整、职责正确（3 分）；缺一层扣 1 分。
- SQL 四个要点各 1 分（4 分），写出关键配置与窗口 TVF 即可。
- Exactly-Once 与 Savepoint 各 1 分（2 分）。
- 指标与告警合理（1 分）。

### 第 30 题（第 16 章，10 分）

**参考答案**

**（1）信息收集与现象确认（2 分）**

- 查看 Web UI：作业拓扑、Checkpoint 历史与失败原因、各算子 BackPressure / busy 指标、异常重启记录。
- 查看 JobManager / TaskManager 日志：OOM 异常栈、GC 日志、Checkpoint 超时或失败信息、Task 失败与重启记录。
- 查看 Prometheus：`flink_jobmanager_job_lastCheckpointDuration`、`lastCheckpointSize`、`flink_taskmanager_job_task_busyTimeMsPerSecond`、`numRecordsIn/OutPerSecond`、`flink_taskmanager_Status_JVM_Memory_Heap_Used`、`flink_jobmanager_numRegisteredTaskManagers`、`numRunningJobs`；观察 Kafka lag 与分区。
- 核对最近是否发生流量突增、数据倾斜、状态增长、配置或代码变更、Checkpoint 存储异常。

**（2）反压与瓶颈定位（2 分）**

- 从 Source 向下游逐个算子观察，找到 `busyTimeMsPerSecond` 高且 `backPressuredTimeMsPerSecond` 低的算子（或从 Sink 向上游回溯），该算子即瓶颈。
- 检查窗口聚合的 key 分布（`category` 是否存在热点）、Kafka 分区数与并行度是否匹配、Sink 写入 Kafka 的吞吐与批量参数、外部系统是否变慢。
- 关注是否因下游延迟导致反压向上游传导，使 Source 消费变慢、Kafka lag 增大。

**（3）内存与 OOM 分析（2 分）**

- 观察 JVM 堆内存曲线与 GC 频率：区分是状态膨胀（HashMap 状态、大 key、窗口状态过大）还是对象 / 缓存泄漏。
- 检查 `table.exec.state.ttl` / State TTL 是否缺失、窗口长度与滑动步长是否过大、key 基数是否持续增长。
- 检查 TaskManager 内存配置（`taskmanager.memory.process.size` 及堆、托管内存、网络缓冲的分配）；RocksDB 场景关注托管内存，堆状态场景关注堆内存与 GC。
- 必要时抓取 thread dump / heap dump 定位大对象；临时扩容或降低并行度以外的方式要先定位根因。

**（4）Checkpoint 与状态分析（2 分）**

- 10 分钟间隔仍频繁超时，说明单次 Checkpoint 耗时接近或超过超时时间：检查 Checkpoint 大小与耗时趋势、`execution.checkpointing.timeout`、`min-pause`、`max-concurrent-checkpoints` 配置。
- 反压导致 Barrier 对齐慢：评估开启 Unaligned Checkpoint；状态过大：使用 RocksDB 增量 Checkpoint、设置 TTL、缩小窗口 / 状态、扩大并行度；检查 Checkpoint 存储（filesystem / 对象存储）带宽、权限、磁盘空间与清理策略。
- 检查是否因 OOM 导致 TaskManager 重启、Checkpoint 中断，形成“重启 → 重放 → 状态重建 → 再次 OOM”的恶性循环。

**（5）修复措施与验证（2 分）**

- 按根因实施：扩容 / 调整并行度与分区数、治理倾斜（MiniBatch、两阶段聚合）、设置状态 TTL、切换 RocksDB 并开启增量 Checkpoint、反压严重时开启 Unaligned Checkpoint、合理调整 Checkpoint 间隔 / 超时、调整内存与网络缓冲、优化 Sink。
- 从 Savepoint 或最近成功的 Checkpoint 恢复作业；观察恢复后的 Checkpoint 耗时与成功率、繁忙度、堆内存、Kafka lag 与下游延迟，确认稳定后再逐步调参；补充监控告警与容量评估。

**评分要点**

- 五个方面各 2 分，共 10 分；每个方面答出 2 个及以上有效要点得 2 分，答出 1 个得 1 分。

---

## 六、实验题参考答案与评分要点（第 31 题，10 分）

**参考答案**

**（1）启动集群并创建主题（2 分）**

```bash
cd docker
docker compose up -d --build

docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:29092 --create --if-not-exists \
  --topic ods_orders --partitions 3 --replication-factor 1
```

**（2）运行 SQL 脚本（2 分）**

```bash
docker compose exec -T jobmanager ./bin/sql-client.sh \
  -f /opt/sql-labs/18-production-practice/01-ecommerce-realtime.sql
```

**（3）生产测试消息并验证窗口结果（2 分）**

```bash
echo '{"order_id":1,"user_id":"u1","category":"phone","amount":6999.00,"status":"PAID","order_time":"2026-12-19 10:00:01"}' | \
  docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:29092 --topic ods_orders

echo '{"order_id":2,"user_id":"u2","category":"book","amount":59.00,"status":"PAID","order_time":"2026-12-19 10:00:20"}' | \
  docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:29092 --topic ods_orders

docker compose logs -f taskmanager | grep -E 'ads_category_gmv|\+I\['
```

预期在 TaskManager 日志看到 `ads_category_gmv` 的 `+I[...]` 输出，包含 `window_start`、`window_end`、`category`、`order_cnt`、`gmv`（例如 `phone` 品类订单数 1、GMV 6999.00）。发送 `order_time = 10:00:20` 的消息用于推进 Watermark，使 `[10:00:00, 10:00:10)` 窗口触发。

**（4）Savepoint 与恢复（2 分）**

```bash
# 查看运行中的作业，记录 Job ID
docker compose exec jobmanager ./bin/flink list -r

# 停止并触发 Savepoint，记录返回的 Savepoint 路径
docker compose exec jobmanager ./bin/flink stop --savepointPath file:///opt/flink/savepoints <job-id>
```

恢复：新开 SQL Client 会话，先设置 Savepoint 路径，再执行与原来相同的 `CREATE TABLE` 与 `INSERT` 语句：

```sql
SET 'execution.savepoint.path' = 'file:///opt/flink/savepoints/savepoint-xxxx';
-- 随后执行相同的 CREATE TABLE / INSERT INTO 语句
```

**（5）Prometheus / Grafana 指标（2 分）**

在 Prometheus 查询或 Grafana **Flink Labs Overview** 面板中可观察（任写 2 个即可）：

- `flink_jobmanager_job_lastCheckpointDuration`
- `flink_jobmanager_job_lastCheckpointSize`
- `flink_taskmanager_job_task_operator_numRecordsInPerSecond`
- `flink_taskmanager_job_task_operator_numRecordsOutPerSecond`
- `flink_taskmanager_job_task_busyTimeMsPerSecond`
- `flink_taskmanager_Status_JVM_Memory_Heap_Used`
- `flink_jobmanager_numRegisteredTaskManagers`
- `flink_jobmanager_numRunningJobs`

**评分要点**

- 集群与主题操作命令正确（2 分）。
- 运行脚本命令正确、作业成功提交（2 分）。
- 消息生产与窗口结果验证正确（2 分）；只发一条或未说明 Watermark 推进扣 1 分。
- Savepoint 触发、停止与 SQL 恢复步骤正确（2 分）。
- 指标名称正确（2 分）；写错指标名或只写 1 个扣 1 分。
