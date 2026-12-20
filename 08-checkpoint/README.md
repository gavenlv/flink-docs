# 第 08 章 Checkpoint、Savepoint 与 Exactly-Once

> 所属阶段：阶段二 · 核心能力 ｜ 难度：⭐⭐⭐ ｜ 前置章节：[第 07 章 状态管理](../07-state/README.md)

## 学习目标

学完本章，你将能够：

- 区分 At-Most-Once、At-Least-Once、Exactly-Once 三种一致性语义
- 说明 Checkpoint 流程：Barrier 注入、对齐、异步快照、完成通知与元数据持久化
- 掌握 Unaligned Checkpoint、增量 Checkpoint 与重启策略的配置方式
- 区分 Checkpoint 与 Savepoint 的用途、存储与恢复行为
- 独立完成“提交 Kafka 作业 → 触发 Savepoint → 停止 → 从 Savepoint 恢复并验证状态”的全流程
- 说明从 Savepoint 恢复时改变并行度的原理与操作方式
- 解释 Kafka Sink 两阶段提交实现端到端 Exactly-Once 的机制与前提条件

## 本章导读

流作业需要 7×24 小时运行，机器故障、网络抖动、代码发布、资源扩缩容都不可避免。Flink 的核心承诺是：**状态算子在故障恢复后仍能保持一致的结果**。实现这一承诺的机制是 Checkpoint；Savepoint 则让我们可以主动、可控地停止作业、升级代码、调整并行度并从指定状态继续运行。

需要明确：Checkpoint 解决 Flink 内部状态的一致性快照；Savepoint 解决作业生命周期管理（升级、迁移、扩缩容）；端到端 Exactly-Once 还需要 Source 可重放、Sink 支持事务或幂等写入，例如 Kafka Sink 的两阶段提交。

```mermaid
flowchart LR
    JM["JobManager<br/>CheckpointCoordinator"] -->|"1. 触发 Checkpoint N"| S["Source<br/>注入 Barrier"]
    S -->|"2. Barrier 下传"| O1["算子 A<br/>对齐并异步快照状态"]
    O1 -->|"3. 继续下传"| O2["算子 B / Sink<br/>异步快照状态"]
    O1 -.->|"4. Ack"| JM
    O2 -.->|"4. Ack"| JM
    JM -->|"5. 完成并持久化元数据"| M["_metadata<br/>notifyCheckpointComplete"]
```

## 一、一致性模型

| 语义 | 含义 | 故障时表现 | 实现要点 |
| --- | --- | --- | --- |
| At-Most-Once | 每条数据最多处理一次 | 可能丢数据，不会重复 | 不开启 Checkpoint 或故障后不重放 |
| At-Least-Once | 每条数据至少处理一次 | 不会丢数据，可能重复 | 开启 Checkpoint 恢复状态，但 Sink 可能重复写出 |
| Exactly-Once | 每条数据对状态的影响恰好一次 | 不丢不重（就 Flink 状态与配合的 Sink 而言） | Checkpoint + 可重放 Source + 事务/幂等 Sink |

**Flink 的 Exactly-Once 指“状态一致性”**。端到端 Exactly-Once 必须满足：Source 支持从 Checkpoint 位点重放（如 Kafka Source）；Sink 支持事务提交（如 Kafka Sink 两阶段提交）或幂等写入；Checkpoint 正常开启并成功完成。

## 二、Checkpoint 机制

### 1. Checkpoint 流程

1. **触发**：JobManager 中的 `CheckpointCoordinator` 按 `execution.checkpointing.interval` 周期性触发 Checkpoint N，向所有 Source 发送 Barrier；
2. **注入 Barrier**：Source 把当前消费位点等状态记录到快照中，并把 Barrier 插入数据流向下游发送；
3. **Barrier 对齐**：有多个输入通道的算子会等待先到通道的 Barrier，后续数据被缓冲，直到所有通道的 Barrier 都到达，确保快照对应一致切面；
4. **异步快照**：算子收到所有输入 Barrier 后触发状态快照。堆后端通常利用写时复制，RocksDB 利用快照机制，快照写入在异步线程完成；
5. **继续下传与 Ack**：算子完成状态快照后把 Barrier 继续下传，同时把快照结果（状态句柄）作为 Ack 返回给 JobManager；
6. **完成通知**：所有算子 Ack 后，JobManager 标记 Checkpoint N 完成，持久化元数据到 Checkpoint 存储，并回调 `notifyCheckpointComplete`，Sink 借此提交事务。

![Checkpoint 流程：Barrier 注入、对齐与状态快照（动图）](../assets/animations/checkpoint-barrier.gif)

> **动图演示**：JobManager 触发 Checkpoint 后，Barrier 从 Source 注入并沿两条并行通道下传；Operator 等待所有通道的 Barrier 到齐后快照状态，Sink 完成 flush 与快照并返回 Ack；所有 Ack 到齐后 JobManager 标记 Checkpoint 完成。

### 2. Barrier 对齐与 Unaligned Checkpoint

| 类型 | 行为 | 优点 | 代价 |
| --- | --- | --- | --- |
| Aligned Checkpoint（默认） | 等待所有输入通道的 Barrier 到达，期间缓冲先到通道的数据 | 实现成熟，快照状态小 | 反压严重时对齐耗时长，Checkpoint 容易超时 |
| Unaligned Checkpoint | Barrier 不等待对齐，越过缓冲数据继续下传，把在途数据一并写入状态 | 反压下显著降低 Checkpoint 延迟 | Checkpoint 体积变大（包含在途数据），恢复时间可能变长 |

```sql
SET 'execution.checkpointing.unaligned.enabled' = 'true';
```

> Unaligned Checkpoint 是缓解反压下 Checkpoint 超时的手段，不是万能药；若作业长期反压，仍应从并行度、数据倾斜、算子性能等根因入手。部分特性与 Unaligned 存在兼容限制，启用前请查阅官方文档并验证。

### 3. Checkpoint 配置项

```sql
SET 'execution.checkpointing.interval' = '5s';
SET 'execution.checkpointing.mode' = 'EXACTLY_ONCE';
SET 'execution.checkpointing.min-pause' = '2s';
SET 'execution.checkpointing.timeout' = '60s';
SET 'execution.checkpointing.max-concurrent-checkpoints' = '1';
SET 'execution.checkpointing.externalized-checkpoint-retention' = 'RETAIN_ON_CANCELLATION';
SET 'execution.checkpointing.unaligned.enabled' = 'false';
SET 'state.backend.type' = 'hashmap';
```

| 配置项 | 说明 | 常见取值 |
| --- | --- | --- |
| `execution.checkpointing.interval` | 两次 Checkpoint 启动的时间间隔 | 生产常用分钟级；实验用 `5s` |
| `execution.checkpointing.mode` | 一致性模式 | `EXACTLY_ONCE`（默认）、`AT_LEAST_ONCE` |
| `execution.checkpointing.timeout` | 单次 Checkpoint 超时时间；`min-pause` 控制最小间隔，`max-concurrent-checkpoints` 控制并发数 | `60s`、`2s`、`1` |
| `execution.checkpointing.externalized-checkpoint-retention` | 作业取消/失败时是否保留外部化 Checkpoint | `RETAIN_ON_CANCELLATION`、`DELETE_ON_CANCELLATION` |
| `execution.checkpointing.unaligned.enabled` | 是否启用 Unaligned Checkpoint | `false`、`true` |
| `execution.checkpointing.incremental` | 是否启用增量 Checkpoint（依赖 RocksDB 等后端） | `true`、`false` |
| `state.checkpoints.dir` | Checkpoint 持久化目录 | `file:///opt/flink/checkpoints` |

**外部化 Checkpoint 保留策略**：`DELETE_ON_CANCELLATION` 在作业取消时删除 Checkpoint；`RETAIN_ON_CANCELLATION` 保留 Checkpoint 元数据与状态文件，便于后续恢复或排查。本地实验使用 `RETAIN_ON_CANCELLATION` 方便观察产物，生产中需配合存储生命周期策略定期清理。

**增量 Checkpoint**：RocksDB 等后端每次只上传相对上一次发生变化的 SST 文件，并在元数据中引用未变化文件，显著减少大状态场景下的 Checkpoint 时间和存储开销：

```sql
SET 'state.backend.type' = 'rocksdb';
SET 'execution.checkpointing.incremental' = 'true';
```

增量 Checkpoint 依赖存储目录中保留历史文件，手工删除历史 Checkpoint 目录可能导致后续恢复失败；具体配置项与支持范围以官方文档为准。

## 三、Checkpoint 与 Savepoint 对比

| 维度 | Checkpoint | Savepoint |
| --- | --- | --- |
| 触发方式 | 框架周期性自动触发 | 用户手动触发（CLI / REST / `flink stop`） |
| 主要用途 | 故障自动恢复 | 计划内停止、升级、迁移、扩缩容、状态备份 |
| 数据格式 | 依赖状态后端，可以是增量、引用历史文件 | 标准化的自包含格式，不依赖增量历史文件 |
| 生命周期 | 由保留数量与外部化策略管理，通常会被覆盖/清理 | 一直保留，直到用户手动删除 |
| 恢复行为 | 主要用于同一作业自动恢复 | 支持恢复，可用于改变并行度、调整算子逻辑（需兼容） |
| 对作业影响 | 轻量、周期性、异步 | 可能带来一定快照开销，可继续运行或停止作业 |
| 存储目录 | `state.checkpoints.dir` | `state.savepoints.dir`（CLI 也可显式指定路径） |

> 简单记忆：**Checkpoint 是给 Flink 自己恢复用的，Savepoint 是给人做运维操作/状态迁移用的。**

## 四、Savepoint 的触发、恢复与扩缩容

### 1. 触发与恢复命令

```bash
# 作业继续运行，只触发 Savepoint
docker compose exec jobmanager ./bin/flink savepoint <job-id> file:///opt/flink/savepoints

# 触发 Savepoint 并停止作业（推荐用于停机升级/迁移）
docker compose exec jobmanager ./bin/flink stop --savepointPath file:///opt/flink/savepoints <job-id>
```

`flink stop` 会优雅停止作业并触发 Savepoint，成功后输出 `file:///opt/flink/savepoints/savepoint-<hex>`。如果作业使用了事件时间窗口，且希望停止前把未触发的窗口输出，可关注 `--drain` 选项（先发送最大 Watermark 再停止），具体行为以官方 CLI 文档为准。

**DataStream / Jar 作业恢复**：

```bash
docker compose exec jobmanager ./bin/flink run \
  -s file:///opt/flink/savepoints/savepoint-<hex> \
  -c com.flinkdocs.ch08.CheckpointDemoJob \
  /opt/flink/java-labs/target/flink-labs-1.0.0.jar \
  kafka:29092 file:///opt/flink/checkpoints
```

**SQL 作业恢复**：SQL Client 没有 `-s` 参数，需要通过配置项 `execution.savepoint.path` 指定 Savepoint。必须**新建 SQL Client 会话**，先 `SET` 再执行与原来相同的 `INSERT`：

```sql
SET 'execution.runtime-mode' = 'streaming';
SET 'execution.savepoint.path' = 'file:///opt/flink/savepoints/savepoint-<hex>';

-- 重新创建与之前一致的表定义（SQL Client 默认内存 Catalog，不跨会话保存）
-- 然后执行与之前完全相同的 INSERT INTO 语句
```

注意：`execution.savepoint.path` 只对当前会话中下一次提交的作业生效；表定义、查询逻辑、字段类型必须与生成 Savepoint 时一致；SQL 作业算子 ID 由 Planner 生成，相同 DDL 与查询通常能得到稳定计划，修改 SQL 前应先在测试环境验证恢复。

### 2. 改变并行度恢复（扩缩容）

Keyed State 按 key group 存储，Savepoint 保存了所有 key group 的状态，恢复时可以改变并行度，Flink 会把 key group 重新分配到新的并行实例。前提是：新并行度不超过 `maxParallelism`（默认通常为 128）；状态算子具有稳定 UID（DataStream 通过 `uid(...)` 指定）；新并行度不超过集群可用 Slot 数（本环境为 4 个 Slot）。

**Java 作业**：

```bash
docker compose exec jobmanager ./bin/flink run \
  -s file:///opt/flink/savepoints/savepoint-<hex> \
  -p 2 \
  -c com.flinkdocs.ch08.CheckpointDemoJob \
  /opt/flink/java-labs/target/flink-labs-1.0.0.jar \
  kafka:29092 file:///opt/flink/checkpoints
```

> 注意：`CheckpointDemoJob` 中显式调用了 `env.setParallelism(1)`，会覆盖命令行 `-p` 参数。要演示 Java 作业扩缩容，需先将并行度改为可配置（或移除硬编码）后重新打包；也可使用下面的 SQL 作业方式演示。

**SQL 作业**：在新会话中设置并行度，再指定 Savepoint 路径并提交相同的 `INSERT`：

```sql
SET 'execution.runtime-mode' = 'streaming';
SET 'parallelism.default' = '2';
SET 'execution.savepoint.path' = 'file:///opt/flink/savepoints/savepoint-<hex>';

-- 重建表定义并执行与原来相同的 INSERT INTO 语句
```

恢复后可在 Web UI 作业拓扑图中看到算子并行度变为 2，TaskManager 的 print 输出应继续基于历史状态累计，而不是从零开始。

## 五、重启策略

作业失败后，Flink 按重启策略决定是否重启以及如何重启。Flink 2.x 通过配置项设置（SQL `SET`、`config.yaml` 或 Java `Configuration` + `RestartStrategyOptions`），不再使用旧版的 `env.setRestartStrategy(...)`：

```sql
SET 'restart-strategy.type' = 'fixed-delay';
SET 'restart-strategy.fixed-delay.attempts' = '3';
SET 'restart-strategy.fixed-delay.delay' = '5s';
```

常见类型包括 `fixed-delay`（固定间隔重试，超过最大次数则失败，由 `restart-strategy.fixed-delay.attempts` 与 `restart-strategy.fixed-delay.delay` 控制）、`failure-rate`（时间窗口内失败次数超过阈值则不再重启）、`exponential-delay`（指数退避）以及不重启；后三者具体配置项见官方文档。

Java 中通过 `Configuration` 配置，对应本仓库 `CheckpointDemoJob.buildConfig`：`CheckpointingOptions.CHECKPOINTING_INTERVAL`、`CHECKPOINTING_CONSISTENCY_MODE`、`EXTERNALIZED_CHECKPOINT_RETENTION`、`CHECKPOINT_STORAGE`、`CHECKPOINTS_DIRECTORY`，`StateBackendOptions.STATE_BACKEND`，以及 `RestartStrategyOptions.RESTART_STRATEGY`、`RESTART_STRATEGY_FIXED_DELAY_ATTEMPTS`、`RESTART_STRATEGY_FIXED_DELAY_DELAY`。

重启流程：作业失败 → 释放资源 → 按策略等待并重启 → 从最近一次**已完成**的 Checkpoint 恢复状态与 Source 位点 → 继续处理；若没有可用 Checkpoint，则从初始状态重新开始。

![故障恢复：从最近完成的 Checkpoint 恢复（动图）](../assets/animations/fault-recovery.gif)

> **动图演示**：Operator 失败后作业按重启策略重启，从最近完成的 Checkpoint 恢复状态与 Kafka 位点，再重放位点之后的记录；恢复后输出继续累计（`count=3 total=350`），状态不丢失、结果不重复。

## 六、端到端 Exactly-Once：Kafka Sink 两阶段提交

```mermaid
sequenceDiagram
    participant JM as "CheckpointCoordinator"
    participant SRC as "Kafka Source"
    participant OP as "有状态算子"
    participant SINK as "Kafka Sink 事务 Producer"
    participant K as "Kafka Broker"
    JM->>SRC: "触发 Checkpoint N，注入 Barrier"
    SRC->>OP: "Barrier 对齐并下传"
    OP->>SINK: "快照算子状态后传递 Barrier"
    SINK->>K: "flush 事务数据（事务保持打开）"
    SINK->>SINK: "快照事务状态"
    SINK-->>JM: "Ack"
    OP-->>JM: "Ack"
    SRC-->>JM: "Ack"
    JM->>JM: "全部 Ack 到齐，标记 Checkpoint N 完成"
    JM-->>SINK: "notifyCheckpointComplete(N)"
    SINK->>K: "commitTransaction 提交事务"
    K-->>SINK: "提交成功，数据对外可见"
```

流程说明：

1. Checkpoint 间隔内，Sink 把数据写入 Kafka 事务，此时数据对下游消费者不可见（未提交）；
2. Barrier 到达 Sink 时，Sink flush 数据并快照当前事务信息，但**不提交事务**；JobManager 确认 Checkpoint N 完成后通知 Sink 调用 `notifyCheckpointComplete`，Sink 才提交事务，数据对外可见；
3. 若作业在提交前失败，恢复时未提交事务会被中止，Flink 从上一个完成的 Checkpoint 恢复 Source 位点与状态并重新处理这部分数据，新事务提交后结果不重不漏。

![端到端 Exactly-Once：Checkpoint + Kafka 两阶段提交（动图）](../assets/animations/exactly-once.gif)

> **动图演示**：数据先写入 Kafka Sink 的事务缓冲区（未提交，对下游不可见）；Barrier 到达时快照状态与位点并 flush，但暂不提交；Checkpoint 完成后才执行 `commitTransaction`，下游随后看到已提交消息。

关键前提与配置：

- **必须开启 Checkpoint**：没有 Checkpoint，Kafka Sink 无法协调事务提交，无法保证 Exactly-Once；
- **事务超时对齐**：Kafka Broker 默认 `transaction.max.timeout.ms=900000`（15 分钟），Flink Kafka Sink 默认 `transaction.timeout.ms` 更大，必须设置 `transaction.timeout.ms` 不超过 Broker 的限制，否则事务初始化可能失败；
- 本仓库 Kafka SQL/Java 示例均显式设置 `'properties.transaction.timeout.ms' = '900000'` 或 `.setProperty("transaction.timeout.ms", "900000")`；事务超时还应大于 Checkpoint 间隔与可能的恢复时间；
- SQL Kafka Sink 需配置 `'sink.delivery-guarantee' = 'exactly-once'` 与事务 ID 前缀（完整示例见 [02-kafka-pipeline.sql](../sql-labs/10-connectors/02-kafka-pipeline.sql)）；Java 中对应 `DeliveryGuarantee.EXACTLY_ONCE`。

## 七、动手实验

先确保本地环境已启动：

```bash
cd docker
docker compose up -d
```

### 实验 1：SQL 配置 Checkpoint 与重启策略

脚本：[01-checkpoint-config.sql](../sql-labs/08-checkpoint/01-checkpoint-config.sql)

```bash
docker compose exec -T jobmanager ./bin/sql-client.sh -f /opt/sql-labs/08-checkpoint/01-checkpoint-config.sql
```

脚本设置每 5 秒触发一次 Checkpoint，生成 50 条数据（每秒 5 条，约运行 10 秒），运行期间通常能完成 1~2 次 Checkpoint。运行期间打开 <http://localhost:8081>，进入作业详情的 **Checkpoints** 页面查看触发次数、完成次数、耗时、大小与对齐时间；也可执行 `docker compose exec jobmanager ls -l /opt/flink/checkpoints` 观察目录。作业正常结束后 Checkpoint 可能按保留策略清理，要观察持久化产物可使用下面的长运行 Kafka 作业。

### 实验 2：SQL Kafka 作业 Savepoint 完整演练

脚本：[02-kafka-savepoint-job.sql](../sql-labs/08-checkpoint/02-kafka-savepoint-job.sql)

**步骤 1：创建主题并写入测试数据**

```bash
cd docker
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:29092 --create --if-not-exists --topic orders-input --partitions 3 --replication-factor 1
docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:29092 --topic orders-input <<'EOF'
{"order_id":1001,"user_id":"alice","amount":100.00,"status":"PAID"}
{"order_id":1002,"user_id":"alice","amount":50.00,"status":"PAID"}
{"order_id":1003,"user_id":"bob","amount":80.00,"status":"PAID"}
{"order_id":1004,"user_id":"alice","amount":30.00,"status":"CANCELLED"}
EOF
```

**步骤 2：提交有状态 Kafka SQL 作业**

在终端 A 中执行以下命令，SQL Client 会输出 `Job ID: ...`，记录该 Job ID：

```bash
docker compose exec jobmanager ./bin/sql-client.sh -f /opt/sql-labs/08-checkpoint/02-kafka-savepoint-job.sql
```

脚本从 `orders-input` 的 `earliest-offset` 读取，过滤 `status = 'PAID'` 后按 `user_id` 聚合 `COUNT(*)` 与 `SUM(amount)`，设置每 5 秒 Checkpoint 与 `RETAIN_ON_CANCELLATION`。流式长运行作业会使终端 A 保持等待；若客户端直接返回，作业仍在集群运行，可用 `flink list -r` 确认。另开终端查看运行状态与输出：

```bash
cd docker
docker compose exec jobmanager ./bin/flink list -r
docker compose logs taskmanager | grep -E '\+I\[|\+U\[|\-U\['
```

预期输出（顺序可能交错）：

```text
+I[alice, 1, 100.00]
-U[alice, 1, 100.00]
+U[alice, 2, 150.00]
+I[bob, 1, 80.00]
```

`CANCELLED` 订单被过滤，不参与聚合；`alice` 累计 2 笔、150.00，`bob` 累计 1 笔、80.00。

**步骤 3：触发 Savepoint 并停止作业**

```bash
docker compose exec jobmanager ./bin/flink stop \
  --savepointPath file:///opt/flink/savepoints <job-id>
```

成功后输出 `Savepoint completed. Path: file:///opt/flink/savepoints/savepoint-xxxxxxxxxxxx`，记下完整 Savepoint 路径。若只想在作业继续运行时生成 Savepoint，可执行 `docker compose exec jobmanager ./bin/flink savepoint <job-id> file:///opt/flink/savepoints`，随后用 `flink cancel <job-id>` 取消作业。

**步骤 4：查看 Savepoint 产物**

执行 `docker compose exec jobmanager ls -l /opt/flink/savepoints`（宿主机对应目录为 `docker/savepoints`），可以看到 `savepoint-xxxxxxxxxxxx` 目录，内部包含 `_metadata` 元数据文件与各算子状态文件。Savepoint 是自包含的，后续恢复只需要该目录。

**步骤 5：从 Savepoint 恢复 SQL 作业**

新建一个 SQL Client 会话（不要复用旧会话）：`docker compose exec jobmanager ./bin/sql-client.sh`。在会话中依次执行以下 SQL，将 `savepoint-xxxxxxxxxxxx` 替换为步骤 3 得到的实际路径；两张表的定义与 `INSERT` 语句从脚本 [02-kafka-savepoint-job.sql](../sql-labs/08-checkpoint/02-kafka-savepoint-job.sql) 原样复制执行：

```sql
SET 'execution.runtime-mode' = 'streaming';
SET 'execution.checkpointing.interval' = '5s';
SET 'execution.checkpointing.mode' = 'EXACTLY_ONCE';
SET 'execution.checkpointing.externalized-checkpoint-retention' = 'RETAIN_ON_CANCELLATION';
SET 'execution.savepoint.path' = 'file:///opt/flink/savepoints/savepoint-xxxxxxxxxxxx';
-- 原样执行脚本中的两条 CREATE TABLE 与 INSERT INTO 语句
```

提交后记录新的 Job ID。`execution.savepoint.path` 会让新作业从 Savepoint 恢复算子状态与 Kafka 消费位点；表定义和 `INSERT` 语句必须与生成 Savepoint 时保持一致。

**步骤 6：写入新数据并验证状态恢复**

```bash
cd docker
docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:29092 --topic orders-input <<'EOF'
{"order_id":1005,"user_id":"alice","amount":200.00,"status":"PAID"}
EOF

docker compose logs -f taskmanager | grep -E '\+I\[|\+U\[|\-U\['
```

预期出现（只处理新消息，不重放旧消息）：

```text
-U[alice, 2, 150.00]
+U[alice, 3, 350.00]
```

如果输出 `+I[alice, 1, 200.00]`，说明状态未恢复；如果旧消息被重新处理导致计数重复，说明消费位点未从 Savepoint 恢复。请检查 `execution.savepoint.path` 是否在提交前设置、路径是否正确、表定义是否一致。

### 实验 3：Java CheckpointDemoJob

代码：[CheckpointDemoJob.java](../java-labs/src/main/java/com/flinkdocs/ch08/CheckpointDemoJob.java)，测试：[CheckpointDemoJobTest.java](../java-labs/src/test/java/com/flinkdocs/ch08/CheckpointDemoJobTest.java)

**实验目的**：掌握 Flink 2.x 通过 `Configuration` + `CheckpointingOptions` / `StateBackendOptions` / `RestartStrategyOptions` 配置 Checkpoint、状态后端与重启策略，并运行 Kafka 有状态作业。

```bash
cd docker
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:29092 --create --if-not-exists --topic user-events --partitions 3 --replication-factor 1
docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:29092 --topic user-events <<'EOF'
alice,100
bob,50
alice,200
EOF
cd ../java-labs && mvn -q clean package -DskipTests
cd ../docker && docker compose exec jobmanager ./bin/flink run \
  -c com.flinkdocs.ch08.CheckpointDemoJob \
  /opt/flink/java-labs/target/flink-labs-1.0.0.jar \
  kafka:29092 file:///opt/flink/checkpoints
docker compose logs -f taskmanager | grep 'running-total'
```

第一个参数是 Kafka 地址（容器内为 `kafka:29092`），第二个参数是 Checkpoint 目录。预期输出：

```text
running-total> user=alice count=1 total=100.00
running-total> user=bob count=1 total=50.00
running-total> user=alice count=2 total=300.00
```

Web UI 作业详情页的 **Checkpoints** 标签可看到每 5 秒一次的 Checkpoint 历史；Checkpoint 目录位于 `file:///opt/flink/checkpoints`（宿主机 `docker/checkpoints`）。本地运行需 Kafka 在宿主机 `localhost:9092` 可访问，默认 Checkpoint 目录为 `file:///tmp/flink-labs-checkpoints`：

```bash
cd java-labs
mvn -q compile exec:exec -Dexec.mainClass=com.flinkdocs.ch08.CheckpointDemoJob
mvn -q test -Dtest=CheckpointDemoJobTest
```

如需对 Java 作业演练 Savepoint，可用 `flink stop --savepointPath file:///opt/flink/savepoints <job-id>` 停止，再用第四节中的 `flink run -s file:///opt/flink/savepoints/savepoint-xxxx -c com.flinkdocs.ch08.CheckpointDemoJob ...` 恢复。恢复后向 `user-events` 再写入一条 `alice,50`，日志应输出 `user=alice count=3 total=350.00`，说明 ValueState 中的计数与金额已从 Savepoint 恢复。

> 扩缩容提示：`CheckpointDemoJob` 硬编码了 `env.setParallelism(1)`，会覆盖 `flink run -p 2`。若要验证 Java 作业以并行度 2 恢复，请先移除该硬编码或改为从参数读取并行度，重新执行 `mvn -q clean package -DskipTests` 后再用 `-p 2` 提交；SQL 作业可直接通过 `SET 'parallelism.default' = '2'` 演示。

## 八、最佳实践与进阶技巧

1. **合理设置 Checkpoint 间隔、`min-pause` 与超时**：间隔太短增加开销，太长增大恢复重放数据量；避免 Checkpoint 连续触发造成资源争抢，超时时间应覆盖状态快照与存储写入耗时。
2. **大状态使用 RocksDB 或 ForSt + 增量 Checkpoint**：减少全量快照压力，保证 Checkpoint 存储可靠且所有节点可访问；反压严重时评估 Unaligned Checkpoint，但其根因仍是反压与数据倾斜。
3. **开启外部化 Checkpoint 保留策略**：生产建议 `RETAIN_ON_CANCELLATION`，同时配置存储生命周期清理历史 Checkpoint。
4. **发布/升级前先做 Savepoint**：用 `flink stop --savepointPath ...` 优雅停止，测试环境验证恢复后再切换，保留旧 Savepoint 直到新作业稳定；为 DataStream 算子设置稳定 `uid("...")`，SQL 作业保持 DDL 与查询逻辑稳定。
5. **端到端 Exactly-Once 要验证事务配置**：确认 Checkpoint 已开启、Kafka Sink 使用 `exactly-once`、`transaction.timeout.ms` 不超过 Broker 限制（默认 900000），并在故障演练中验证不丢不重。
6. **监控 Checkpoint 指标**：关注最近一次 Checkpoint 耗时、大小、失败次数、对齐时间、重启次数，相关指标在第 13 章接入 Prometheus 与 Grafana。

## 九、常见坑与排查

| 现象 | 可能原因 | 排查与处理 |
| --- | --- | --- |
| Checkpoint 一直失败或超时 | 存储目录无权限/不可达；状态过大；反压导致 Barrier 对齐慢；超时时间过短 | 检查 `state.checkpoints.dir` 与权限；查看 Web UI Checkpoint 指标；治理反压与状态大小；增大超时；评估 Unaligned |
| 作业失败后没有自动重启 | 未配置重启策略，或重启次数耗尽 | 检查 `restart-strategy.type` 与 `attempts`；查看 JobManager 日志中的重启记录与失败原因 |
| 作业失败后数据重复 | 未开启 Checkpoint、Sink 不支持事务、或 Sink 为 At-Least-Once | 开启 Checkpoint；使用 Kafka Sink `exactly-once` 或幂等 Sink；确认 Source 可从 Checkpoint 位点恢复 |
| Kafka Sink 报事务超时或初始化失败 | `transaction.timeout.ms` 大于 Broker 的 `transaction.max.timeout.ms`（默认 900000） | 将 `transaction.timeout.ms` 设置为不超过 900000，并确保大于 Checkpoint 间隔 |
| 从 Savepoint 恢复失败 | 路径写错；SQL 表定义或查询变化；Java 算子 UID/状态名称/类型变化；并行度超过 maxParallelism | 核对 Savepoint 路径与 `_metadata`；保持 DDL/查询与算子 UID 稳定；并行度不超过 maxParallelism；恢复前先演练 |
| SQL 设置 `execution.savepoint.path` 后仍从零开始 | SET 未在同一会话、INSERT 之前执行；表定义不一致；使用了 Checkpoint 而非 Savepoint | 在同一会话中先 `SET` 再执行相同的 `INSERT`；确认 Savepoint 路径正确 |
| `flink run -s ... -p 2` 并行度没有变化 | 作业代码硬编码了 `env.setParallelism(...)`，覆盖了命令行参数 | 移除硬编码或改为可配置参数；SQL 作业使用 `parallelism.default` |
| 取消作业后 Checkpoint 被删除，或增量 Checkpoint 恢复失败 | 未设置 `RETAIN_ON_CANCELLATION`；增量 Checkpoint 依赖的历史文件被清理 | 设置 `execution.checkpointing.externalized-checkpoint-retention = 'RETAIN_ON_CANCELLATION'`；配置存储生命周期时为增量 Checkpoint 预留足够保留时间 |

## 十、本章小结

- Flink 一致性语义分为 At-Most-Once、At-Least-Once、Exactly-Once；端到端 Exactly-Once 需要 Checkpoint、可重放 Source 与事务/幂等 Sink 共同保证。
- Checkpoint 由 JobManager 周期性触发，经过 Barrier 注入、对齐、异步状态快照、Ack 汇总、元数据持久化与完成通知；Unaligned 跳过对齐缓解反压超时，增量 Checkpoint 依赖 RocksDB 等后端只上传变化文件。
- Checkpoint 用于故障恢复，Savepoint 用于计划内停止、升级、迁移与扩缩容，是自包含的标准化快照；Savepoint 可通过 `flink savepoint` 触发、`flink stop --savepointPath` 停止并触发，恢复使用 `flink run -s <path>` 或 SQL `execution.savepoint.path`。
- Keyed State 按 key group 存储，支持从 Savepoint 以新并行度恢复；Java 通过 `-p`，SQL 通过 `parallelism.default`，注意硬编码并行度会覆盖命令行参数。
- 重启策略通过 `restart-strategy.type` 等配置项设置，Flink 2.x 不再使用 `env.setRestartStrategy(...)`。
- Kafka Sink 通过事务两阶段提交实现端到端 Exactly-Once，必须开启 Checkpoint 并对齐 `transaction.timeout.ms`。

## 十一、自测题

1. **选择题**：下列关于 Checkpoint 与 Savepoint 的说法，正确的是？
   A. Savepoint 只能用于故障自动恢复
   B. Checkpoint 是自包含格式，不依赖增量历史文件
   C. Savepoint 由用户手动触发，可用于升级、迁移和改变并行度
   D. 开启 Checkpoint 后，写入任何外部系统都能自动实现端到端 Exactly-Once
2. **简答题**：简述 Checkpoint 的完整流程，并说明 Barrier 对齐的作用；什么场景下应考虑 Unaligned Checkpoint，它有什么代价？
3. **操作题**：写出从 SQL 作业触发 Savepoint、停止作业、再从 Savepoint 恢复的核心命令与 SQL 步骤（包括查看 Savepoint 路径和验证状态恢复的方法）。
4. **操作题**：一个 Kafka Sink 作业使用 Exactly-Once，Checkpoint 间隔为 1 分钟，启动后报事务超时。请分析可能原因并给出修复方案。
5. **简答题**：从 Savepoint 恢复并改变并行度时，为什么 Keyed State 可以正确重分配？需要满足哪些前提条件？

<details>
<summary>参考答案</summary>

1. **C**。Savepoint 由用户手动触发，用于计划内运维操作；Checkpoint 依赖状态后端、可能包含增量文件，主要用于故障恢复；端到端 Exactly-Once 还需要 Source 与 Sink 的配合。
2. JobManager 的 CheckpointCoordinator 周期性触发 Checkpoint，向 Source 注入 Barrier；Source 快照位点后把 Barrier 下传；多输入算子等待所有通道的 Barrier 到达（对齐），期间缓冲先到通道的数据，确保快照对应一致的数据切面；算子异步快照状态并把 Barrier 继续下传，完成后向 JobManager 返回 Ack；所有 Ack 到齐后 JobManager 持久化元数据并通知算子 `notifyCheckpointComplete`，Sink 提交事务。作业明显反压、Barrier 对齐导致 Checkpoint 频繁超时时可启用 Unaligned Checkpoint（`execution.checkpointing.unaligned.enabled = true`），代价是 Checkpoint 需保存在途数据、体积变大、恢复时间可能变长，且部分特性存在兼容限制。
3. 核心步骤：`docker compose exec jobmanager ./bin/flink stop --savepointPath file:///opt/flink/savepoints <job-id>`；从输出中记录 `file:///opt/flink/savepoints/savepoint-xxxx`；`docker compose exec jobmanager ls -l /opt/flink/savepoints` 确认产物；新建 SQL Client 会话，先执行 `SET 'execution.savepoint.path' = 'file:///opt/flink/savepoints/savepoint-xxxx';`，重建相同的表定义并执行相同的 `INSERT`；向 Kafka 写入一条新消息，观察 TaskManager 日志中累计值在原有基础上继续增长且旧消息未被重放。
4. 可能原因：Flink Kafka Sink 的 `transaction.timeout.ms` 大于 Broker 的 `transaction.max.timeout.ms`（默认 900000），或事务超时时间不足以覆盖 Checkpoint 间隔与恢复时间。修复：在 SQL 中设置 `'properties.transaction.timeout.ms' = '900000'`（Java 中 `.setProperty("transaction.timeout.ms", "900000")`），确保不超过 Broker 上限；同时保证 Checkpoint 间隔小于事务超时时间并开启 Checkpoint。
5. Keyed State 按 key group 存储，Savepoint 保存了所有 key group 的状态；恢复时 Flink 按新的并行度重新划分 key group 到各个并行实例，同一个 key 的状态不会被拆分。前提条件：新并行度不超过 `maxParallelism`；算子具有稳定的 UID（DataStream 使用 `uid(...)`）；状态名称、类型与序列化器兼容；SQL 作业保持表定义与查询逻辑稳定；集群有足够 Slot。

</details>

## 十二、官方参考

- Flink 2.3 文档 · Checkpointing：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/datastream/fault-tolerance/checkpointing/>
- Flink 2.3 文档 · State Backends：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/datastream/fault-tolerance/state_backends/>
- Flink 2.3 文档 · Checkpoints（运维）：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/ops/state/checkpoints/>
- Flink 2.3 文档 · Savepoints：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/ops/state/savepoints/>
- Flink 2.3 文档 · 作业提交 CLI（`run -s` / `stop` / `savepoint`）：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/deployment/cli/>
- Flink 2.3 文档 · Kafka 连接器（Exactly-Once 与事务配置）：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/connectors/datastream/kafka/>
