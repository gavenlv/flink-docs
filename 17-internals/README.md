# 第 17 章 内核与源码

> 所属阶段：阶段四 · 专家进阶 ｜ 难度：⭐⭐⭐ ｜ 前置章节：[第 02 章 架构与核心概念](../02-architecture/README.md)、[第 06 章 时间语义、Watermark 与窗口](../06-time-watermark/README.md)、[第 07 章 状态管理](../07-state/README.md)、[第 08 章 Checkpoint、Savepoint 与 Exactly-Once](../08-checkpoint/README.md)

## 学习目标

学完本章，你将能够：

- 说出 Flink 源码的主要模块与包结构，知道遇到问题该去哪个模块找答案
- 画出作业提交与图转换链路（StreamGraph → JobGraph → ExecutionGraph）及调度与部署流程
- 描述 Task 生命周期、Slot 分配与 `DefaultScheduler` 的关键步骤
- 解释网络栈、`NetworkBufferPool` / `LocalBufferPool` 与 credit-based 流控如何形成反压，并说出 TaskManager 内存区域与 `MemoryManager` / `MemorySegment` 的职责
- 画出 Checkpoint 从触发、Barrier 对齐、异步快照到完成确认的关键调用链
- 比较 HashMap、EmbeddedRocksDB、ForSt 三种状态后端的实现差异
- 描述 Flink SQL 从解析、校验、优化到 `ExecNode` 与 `Transformation` 的编译流程，以及 CEP 中 `NFA` / `NFACompiler` / `CepOperator` 的协作

## 本章导读

走到专家阶段，你需要具备“**能读懂关键流程**”的能力：不要求逐行读完 Flink 源码，但要能在遇到性能、状态、Checkpoint、SQL 执行计划问题时，快速定位到正确的模块与类，画出调用链并与运行时现象对应起来。

本章按“**入口 → 图与调度 → Task 运行时 → 网络与内存 → Checkpoint 与状态 → SQL 与 CEP**”的顺序组织。所有类名均来自 Flink 源码；Flink 2.x 对部分模块做过重构（例如 RocksDB 状态后端迁移、SQL 规划器的 `ExecNode` 体系），包路径可能随版本调整，**阅读时请以你本地检出的 Flink 2.3.1 源码为准**。

```mermaid
flowchart TB
    subgraph Client["API 与客户端"]
        DS["DataStream API<br/>StreamExecutionEnvironment"]
        SQL["SQL<br/>TableEnvironmentImpl → CalciteParser / Planner"]
        CLI["CLI / RestClusterClient"]
    end
    subgraph Graph["图与调度（flink-runtime）"]
        SG["StreamGraph → JobGraph"]
        JM["Dispatcher / JobMaster → DefaultExecutionGraph"]
        SCH["DefaultScheduler / ResourceManager / SlotManager"]
    end
    subgraph Runtime["Task 运行时"]
        TE["TaskExecutor → Task → StreamTask → OperatorChain"]
        NET["网络栈：ResultPartition / SingleInputGate / BufferPool"]
        MEM["内存：MemoryManager / MemorySegment"]
    end
    subgraph State["状态与容错"]
        CP["CheckpointCoordinator / CheckpointBarrier"]
        SB["StateBackend：HashMap / RocksDB / ForSt"]
    end
    SQL --> SG
    DS --> SG
    CLI --> JM
    SG --> JM
    JM --> SCH
    SCH --> TE
    TE --> NET
    TE --> MEM
    TE --> CP
    CP --> SB
```

## 核心概念

### 一、源码模块地图与阅读方法

| 模块 | 主要职责 | 你会关心的包 / 类 |
| --- | --- | --- |
| `flink-core` | 配置、类型系统、基础数据结构、内存段 | `org.apache.flink.configuration.*`、`org.apache.flink.api.common.typeinfo.*`、`org.apache.flink.core.memory.MemorySegment` |
| `flink-runtime` | JobGraph、调度、Task 执行、网络、内存、Checkpoint、状态接口 | `org.apache.flink.runtime.*` |
| `flink-streaming-java` | DataStream API、StreamGraph、算子、`StreamTask` | `org.apache.flink.streaming.api.*`、`org.apache.flink.streaming.runtime.*` |
| `flink-clients` | 命令行与集群客户端 | `CliFrontend`、`PackagedProgram`、`RestClusterClient` |
| `flink-state-backends` | RocksDB、ForSt 等状态后端实现 | `flink-statebackend-rocksdb`、`flink-statebackend-forst` |
| `flink-table` | Table API、SQL 解析、规划器、运行时 | `flink-table-planner`、`flink-table-runtime`、`flink-sql-parser` |
| `flink-cep` | 复杂事件处理 | `org.apache.flink.cep.*` |
| `flink-kubernetes-operator` | Kubernetes Operator（独立仓库） | `FlinkDeployment` 调谐逻辑 |

**阅读方法**：

1. **从入口跟调用链**：先找入口方法（如 `execute()`、`triggerCheckpoint()`、`executeSql()`），顺着调用往下读，不要从工具类开始；
2. **先看接口与主干，再看实现细节**：例如先看 `Scheduler`、`StateBackend`、`CheckpointStorage` 接口，再看 `DefaultScheduler`、`HashMapStateBackend`；
3. **用测试用例当文档**：模块的单元测试通常包含最小构造与断言，是理解类协作的好入口（例如 `flink-runtime` 中 Checkpoint 相关的测试类）；
4. **结合运行时现象**：用 Web UI 的 JobGraph、ExecutionGraph 顶点、Checkpoint 历史与源码对象对应；
5. **记录版本**：笔记中写明 Flink 版本与 commit，避免把 1.x 的类名套到 2.x。

### 二、作业提交与图转换

一条 DataStream 作业会经历 **StreamGraph → JobGraph → ExecutionGraph** 三次图转换：

| 图 | 生成位置 | 关键类 | 作用 |
| --- | --- | --- | --- |
| StreamGraph | 客户端 | `StreamExecutionEnvironment`、`StreamGraphGenerator` | 描述逻辑数据流：算子、边、并行度、分区策略 |
| JobGraph | 客户端 | `StreamingJobGraphGenerator`、`JobGraph` | 物理执行图：算子链（Operator Chain）、Slot 共享组、中间结果 |
| ExecutionGraph | JobMaster | `DefaultExecutionGraph`、`DefaultExecutionGraphBuilder` | 运行期调度图：并行执行顶点（ExecutionVertex）、执行状态、故障重启 |

关键角色：

- `CliFrontend` / `PackagedProgram`：解析 `flink run` 参数、加载用户 Jar 的 `main()`；
- `RestClusterClient`：通过 REST 把 JobGraph 提交给集群；
- `Dispatcher`：接收作业提交，为每个作业创建 `JobMaster`（及 `JobManagerRunner`）；
- `JobMaster`：构建并维护 `ExecutionGraph`，与 `ResourceManager` 申请 Slot、向 `TaskExecutor` 部署 Task；
- `ResourceManager` 与 `SlotManager`：管理 TaskManager 注册与 Slot 供给；`JobMaster` 侧通过 `SlotPool` 管理已申请的 Slot；
- `Scheduler` / `DefaultScheduler`：决定 ExecutionVertex 何时、部署到哪个 Slot，处理失败与重启。

```mermaid
sequenceDiagram
    participant C as Client
    participant D as Dispatcher
    participant JM as JobMaster
    participant RM as ResourceManager
    participant TM as TaskExecutor
    C->>C: StreamGraphGenerator 生成 StreamGraph
    C->>C: StreamingJobGraphGenerator 生成 JobGraph
    C->>D: 提交 JobGraph
    D->>JM: 创建 JobMaster
    JM->>JM: 构建 DefaultExecutionGraph
    JM->>RM: 请求 Slot
    RM-->>JM: 分配 Slot
    JM->>TM: 提交 Task 部署描述
    TM-->>JM: Task 状态更新
```

### 三、Task 生命周期与调度

| 阶段 | 关键类 | 说明 |
| --- | --- | --- |
| 进程启动 | `TaskManagerRunner`、`TaskExecutor` | 解析配置、初始化 `TaskManagerServices`、向 ResourceManager 注册 |
| Slot 提供 | `TaskSlot`、`SlotPool` | TaskExecutor 把 Slot 提供给集群，JobMaster 的 `SlotPool` 持有并分配 |
| 部署 | `Task` | TaskExecutor 收到部署描述后创建 `Task`，准备输入输出与状态 |
| 执行 | `StreamTask`、`OperatorChain` | `StreamTask` 驱动算子链：`initializeState` → `open` → 循环处理数据 → `checkpoint` → `close` |
| 状态流转 | `ExecutionState` | `CREATED → SCHEDULED → DEPLOYING → RUNNING → FINISHING → FINISHED`，异常分支为 `FAILED`、`CANCELING`、`CANCELED` |
| 失败处理 | `DefaultScheduler`、重启策略 | Task 失败上报到 ExecutionGraph，触发重启策略，按最新 Checkpoint 恢复 |

**调度要点**：

- **Slot 共享**：同一 SlotSharingGroup 的不同算子 Subtask 可共享一个 Slot，这是 Flink 链式执行与资源复用的基础；
- **算子链**：`StreamingJobGraphGenerator` 会尽量把满足条件的算子合并到同一个 Task（同并行度、Forward 连接等），减少序列化与网络开销；
- **失败重启**：重启时 ExecutionGraph 会取消相关 Task、重新申请 Slot、从最近成功的 Checkpoint 恢复状态并重新部署。

### 四、网络栈与流控

| 组件 | 包 / 职责 |
| --- | --- |
| `ResultPartition` | 上游算子的输出分区，包含多个 `ResultSubpartition`，缓存待发送的 `Buffer` |
| `SingleInputGate` | 下游算子的输入门，管理多个 `InputChannel`，从上游拉取数据 |
| `NetworkBufferPool` | TaskManager 级别共享的 `MemorySegment` 缓冲池，按需分配给各 `LocalBufferPool` |
| `LocalBufferPool` | 每个 `ResultPartition` / `InputGate` 的本地缓冲池，向 `NetworkBufferPool` 申请与归还缓冲 |
| `MemorySegment` | 网络缓冲与内存管理的基本内存块（可堆内或堆外） |
| credit-based 流控 | 下游按可用缓冲向上游发放 credit，上游只在有 credit 时发送数据 |

```mermaid
flowchart LR
    subgraph Up["上游 Task"]
        OP1["算子输出"] --> RP["ResultPartition<br/>ResultSubpartition"]
    end
    subgraph Net["网络层（Netty）"]
        CH["TCP 连接<br/>Buffer 传输"]
    end
    subgraph Down["下游 Task"]
        IG["SingleInputGate<br/>InputChannel"] --> OP2["算子输入"]
    end
    RP -->|"有 credit 才发送"| CH --> IG
    IG -.->|"消费后归还 credit"| RP
    NBP["NetworkBufferPool"] --> LBP1["LocalBufferPool"] --> RP
    NBP --> LBP2["LocalBufferPool"] --> IG
```

**与反压的关系**：当下游处理慢，`SingleInputGate` 缓冲耗尽，credit 不再发放；上游 `ResultPartition` 缓冲写满，算子输出阻塞；阻塞继续向上游传播直到 Source。这就是第 16 章中 `busyTimeMsPerSecond` 与 `backPressuredTimeMsPerSecond` 指标背后的机制。

### 五、内存管理

TaskManager 的进程内存由多个区域组成，理解它们有助于定位 OOM 与调参：

| 内存区域 | 说明 | 相关配置键 |
| --- | --- | --- |
| JVM 元空间 / 开销 | Metaspace、线程栈、JVM 自身开销 | `taskmanager.memory.jvm-metaspace.size`、`taskmanager.memory.jvm-overhead.min/max` |
| Framework 堆 / 堆外 | Flink 框架自身使用 | `taskmanager.memory.framework.heap.size`、`taskmanager.memory.framework.off-heap.size` |
| Task 堆 / 堆外 | 用户算子与状态（HashMap 状态后端） | `taskmanager.memory.task.heap.size`、`taskmanager.memory.task.off-heap.size` |
| Managed Memory | 由 `MemoryManager` 管理，供批处理算子、RocksDB 等使用 | `taskmanager.memory.managed.size` / `taskmanager.memory.managed.fraction` |
| 网络缓冲 | 网络栈使用，由 `NetworkBufferPool` 分配 | `taskmanager.memory.network.min/max`、`taskmanager.memory.network.fraction` |

- `MemoryManager` 负责申请与归还 `MemorySegment`，统一管理内存配额；
- `MemorySegment` 是内存抽象，屏蔽堆内与堆外差异；
- `TaskManagerServices` 在 TaskManager 启动时创建 `MemoryManager`、`NetworkBufferPool`、`TaskSlotTable` 等基础服务；
- RocksDB 的原生内存与 Managed Memory 相关，配置不当时可能表现为容器整体 OOM（第 16 章）。

### 六、Checkpoint 流程与状态实现

#### 1. Checkpoint 关键调用链

| 阶段 | 关键类 | 职责 |
| --- | --- | --- |
| 触发 | `CheckpointCoordinator` | JobMaster 中定时触发 Checkpoint，生成 `CheckpointBarrier` 与 `CheckpointOptions` |
| 注入与对齐 | `StreamTask`、`CheckpointedInputGate`、`BarrierAligner` | Source 注入 Barrier；算子等待所有输入通道 Barrier 对齐（Unaligned 模式跳过对齐） |
| 快照 | `AbstractStreamOperator`、`SnapshotStrategy`、`OperatorSnapshotFutures` | 算子调用状态后端的 `snapshotState`，异步写入状态快照 |
| 持久化 | `CheckpointStorage`、`CheckpointStreamFactory` | 将状态元数据与数据写入 `state.checkpoints.dir` 指定的存储 |
| 确认 | `CheckpointResponder`、`CompletedCheckpointStore` | Task 上报确认，Coordinator 收齐后生成 `CompletedCheckpoint`，回调 `CheckpointListener.notifyCheckpointComplete` |
| 恢复 | `StateBackend`、`CheckpointStorage` | 失败或重启时从最近 Checkpoint / Savepoint 恢复状态 |

```mermaid
sequenceDiagram
    participant CC as CheckpointCoordinator
    participant ST as StreamTask
    participant OP as AbstractStreamOperator
    participant SB as StateBackend
    participant CS as CheckpointStorage
    CC->>ST: 触发 Checkpoint（携带 CheckpointBarrier）
    ST->>ST: Source 注入 Barrier，下游按通道对齐
    ST->>OP: snapshotState（Barrier 到达算子）
    OP->>SB: 通过 SnapshotStrategy 快照键控/算子状态
    SB->>CS: 异步写入状态快照与元数据
    OP-->>ST: 返回 OperatorSnapshotFutures
    ST-->>CC: 上报 Checkpoint 确认
    CC->>CC: 收齐确认，生成 CompletedCheckpoint
    CC-->>OP: notifyCheckpointComplete
```

#### 2. 状态后端实现对比

| 状态后端 | 实现类 | 存储位置 | 特点 |
| --- | --- | --- | --- |
| HashMap | `HashMapStateBackend`、`HeapKeyedStateBackend` | JVM 堆 | 读写快、受堆内存与 GC 限制，适合小状态 |
| EmbeddedRocksDB | `EmbeddedRocksDBStateBackend`、`RocksDBKeyedStateBackend`（`flink-state-backends/flink-statebackend-rocksdb` 模块） | 本地 RocksDB | 支持大状态与增量 Checkpoint，受磁盘与本地 IO 影响 |
| ForSt | `ForStStateBackend`（`flink-state-backends/flink-statebackend-forst` 模块） | 存算分离架构 | 面向云原生与存算分离场景，2.x 新增能力 |

- `KeyedStateBackend` 是键控状态后端接口，按 KeyGroup 组织状态，支持并行度变化时的状态重分布；
- `StateTable` 是键控状态的表格化抽象，HashMap、RocksDB、ForSt 各有实现；
- `StateBackend` 负责创建键控状态后端与算子状态后端，并配合 `CheckpointStorage` 完成快照与恢复；
- 2.x 中 RocksDB 相关类经历了包迁移，阅读时以 `flink-state-backends` 模块为准。

### 七、SQL 编译执行流程

Flink SQL 从一条 SQL 文本到可执行作业，大致经历以下阶段：

```mermaid
flowchart LR
    A["SQL 文本<br/>TableEnvironmentImpl.executeSql"] --> B["解析：CalciteParser /<br/>Calcite SqlParser"]
    B --> C["校验：SqlValidator +<br/>Catalog / 类型系统"]
    C --> D["转换：Planner / FlinkPlannerImpl<br/>生成 RelNode"]
    D --> E["优化：规则优化 +<br/>VolcanoPlanner 代价优化"]
    E --> F["物理计划：FlinkPhysicalRel /<br/>StreamPhysicalRel"]
    F --> G["ExecNode 树 / ExecGraph"]
    G --> H["生成 Transformation"]
    H --> I["StreamGraphGenerator →<br/>StreamingJobGraphGenerator → JobGraph"]
```

| 阶段 | 关键类 | 说明 |
| --- | --- | --- |
| 入口 | `TableEnvironmentImpl` | 执行 SQL、管理 Catalog 与配置，调用 `Planner` |
| 解析 | `CalciteParser`（封装 Calcite `SqlParser`） | Flink 的 SQL 语法扩展由 `flink-sql-parser` 模块生成（`FlinkSqlParserImpl`） |
| 校验 | Calcite `SqlValidator` + Flink Catalog | 解析表、列、函数、类型，校验语义 |
| 关系转换 | `Planner`、`FlinkPlannerImpl` | 把 SqlNode 转为 RelNode；历史版本中的 `BlinkPlanner` 已合并为默认 `Planner` 实现 |
| 优化 | Flink 优化器规则、Calcite `VolcanoPlanner` | 逻辑优化（谓词下推、列裁剪、聚合拆分等）与基于代价的物理优化 |
| 物理节点 | `FlinkPhysicalRel`、`StreamPhysicalRel` | 描述物理算子（如流上的聚合、连接、窗口） |
| 执行节点 | `ExecNode`、`ExecGraph`、`StreamExecNode` | Flink 1.15+ 引入的 ExecNode 体系，负责生成 `Transformation` |
| 图生成 | `Transformation`、`StreamGraphGenerator` | 把 `ExecNode` 翻译为 `Transformation`，进入 DataStream 图转换流程 |

> **读源码提示**：不同版本规划器内部类名变化较大（如 `BlinkPlanner` 与 `ExecNode` 体系），读 `flink-table-planner` 时先确认 `Planner` 接口与 `ExecNode` 的翻译入口，再向下追踪。

### 八、CEP：NFA 与 CepOperator

| 组件 | 类 | 职责 |
| --- | --- | --- |
| 模式定义 | `Pattern` | 描述事件序列、量词、条件、时间约束 |
| 编译器 | `NFACompiler` | 把 `Pattern` 编译为 `NFA`（状态、边、条件） |
| 自动机 | `NFA` | 处理事件，计算匹配结果与超时 |
| 共享缓冲 | `SharedBuffer` | 缓存已到达事件，供后续匹配与输出使用 |
| 计算状态 | `ComputationState` | 记录当前匹配进度（状态、已匹配事件、时间戳） |
| 算子 | `CepOperator` | Keyed Operator，持有 NFA 状态，处理事件、Watermark 与定时器 |

`CepOperator` 的关键逻辑：每条事件到来时推进 `NFA`，把中间状态写入 Keyed State（NFA 状态与共享缓冲），当匹配完成时输出结果；事件时间下通过注册定时器处理模式超时，Watermark 推进时触发超时分支。第 11 章的 `CepFraudJob` 与 `MATCH_RECOGNIZE` 最终都会落到这套机制上。

## 原理深入

### 1. 为什么是三次图转换

- **StreamGraph** 是逻辑图，保留用户 API 语义与分区策略，便于调试与优化；
- **JobGraph** 是提交给集群的物理图，完成算子链与 Slot 共享组划分，决定 Task 的边界；
- **ExecutionGraph** 是运行期图，把每个 JobVertex 展开为并行 ExecutionVertex，记录每个 Execution 的状态、位置与失败次数，是调度、重启与 Checkpoint 恢复的基础。

### 2. 调度与故障恢复

`DefaultScheduler` 负责把 ExecutionVertex 分配给 Slot 并部署 Task；当某个 Execution 失败时，ExecutionGraph 根据连接关系决定需要重启哪些顶点（Region failover 等），配合重启策略取消并重新部署，再从最近成功的 Checkpoint 恢复状态。理解这一点就能解释：**为什么算子链或 Slot 共享变化会影响恢复行为与状态映射**。

### 3. credit-based 流控与异步快照

旧版基于 TCP 窗口的流控存在缓冲过大、反压传播慢的问题；credit-based 流控让下游按**实际可用缓冲数量**显式授权上游发送，反压传播更快、网络内存更可控，代价是网络缓冲过小时可能吞吐受限。Checkpoint 侧，Barrier 对齐保证所有输入通道在同一逻辑时间点截断数据；算子快照分同步与异步阶段：同步阶段冻结状态视图，异步阶段写入存储。RocksDB 增量 Checkpoint 只上传变化的 SST 文件，ForSt 则进一步面向存算分离架构设计。

## 动手实验

> 本章实验以**源码定位与调用链绘制**为主，不要求逐行阅读源码；不需要运行 GKE 或额外依赖。

### 实验 1：获取并定位关键类

**目的**：熟悉源码目录与类所在模块。

```bash
# 获取源码（tag / 分支以 GitHub 实际为准，例如 release-2.3.1）
git clone --depth 1 --branch release-2.3.1 https://github.com/apache/flink.git flink-src
cd flink-src

# 定位关键类（示例）
grep -rn "class StreamGraphGenerator" --include=*.java flink-streaming-java
grep -rn "class StreamingJobGraphGenerator" --include=*.java flink-streaming-java
grep -rn "class DefaultExecutionGraph" --include=*.java flink-runtime
grep -rn "class CheckpointCoordinator" --include=*.java flink-runtime
grep -rn "class DefaultScheduler" --include=*.java flink-runtime
grep -rn "class NetworkBufferPool" --include=*.java flink-runtime
grep -rn "class MemoryManager" --include=*.java flink-runtime
grep -rn "class NFACompiler" --include=*.java flink-cep
```

**预期结果**：每条命令输出对应类所在的 `src/main/java` 路径。若某个类找不到，记录实际路径与版本差异（例如 RocksDB 相关类位于 `flink-state-backends` 模块）。

### 实验 2：对照 Web UI 观察 JobGraph 与 ExecutionGraph

**目的**：把源码中的图概念与运行时界面联系起来。

```bash
cd java-labs
mvn -q clean package -DskipTests

cd ../docker
docker compose up -d --build
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:29092 --create --if-not-exists \
  --topic user-events --partitions 3 --replication-factor 1
docker compose exec jobmanager ./bin/flink run -d \
  -c com.flinkdocs.ch08.CheckpointDemoJob \
  /opt/flink/java-labs/target/flink-labs-1.0.0.jar \
  kafka:29092 file:///opt/flink/checkpoints
```

打开 Web UI 的作业详情：

- **Overview 拓扑图**对应 JobGraph 的 JobVertex 与算子链；点击算子查看 **SubTasks**，对应 ExecutionGraph 中的并行 ExecutionVertex；
- **Checkpoints** 页面的一次成功记录，对应 `CheckpointCoordinator` 触发的一次完整流程；
- 用 `curl -s http://localhost:8081/jobs/<job-id>/vertices/<vertex-id>` 查看该顶点的指标与状态。

### 实验 3：绘制三条关键调用链（源码阅读笔记）

**目的**：完成从“知道类名”到“理解协作”的跨越。请新建个人笔记文件（不必提交到仓库），按以下模板整理：

```markdown
# 源码阅读笔记：<主题>
- Flink 版本 / commit：
- 入口类与方法：
- 调用链（类.方法 → 类.方法 → ...）：
- 关键数据结构：
- 与运行时现象 / 配置键的对应：
- 疑问与待验证点：
```

**练习 1：作业提交调用链**（提示：从 `StreamExecutionEnvironment.execute()` 出发）

```text
StreamExecutionEnvironment.execute() → getStreamGraph() / StreamGraphGenerator
  → StreamingJobGraphGenerator.createJobGraph() → RestClusterClient.submitJob()
  → Dispatcher.submitJob() → JobMaster / DefaultExecutionGraphBuilder
  → DefaultScheduler → TaskExecutor.submitTask()
  → Task → StreamTask → OperatorChain
```

**练习 2：Checkpoint 调用链**（提示：从 `CheckpointCoordinator` 触发开始，到 `notifyCheckpointComplete` 结束）

```text
CheckpointCoordinator.triggerCheckpoint() → StreamTask 注入/接收 CheckpointBarrier
  → CheckpointedInputGate / BarrierAligner 对齐 → AbstractStreamOperator.snapshotState()
  → SnapshotStrategy → StateBackend / KeyedStateBackend
  → OperatorSnapshotFutures（异步写入 CheckpointStorage）
  → CheckpointResponder 上报确认 → CompletedCheckpointStore 保存 CompletedCheckpoint
  → CheckpointListener.notifyCheckpointComplete()
```

**练习 3：SQL 编译调用链**（提示：从 `TableEnvironmentImpl.executeSql()` 出发）

```text
TableEnvironmentImpl.executeSql() → CalciteParser 解析为 SqlNode → SqlValidator 校验
  → Planner / FlinkPlannerImpl 转为 RelNode → 优化器规则 + VolcanoPlanner
  → FlinkPhysicalRel / StreamPhysicalRel → ExecNode 树（ExecGraph）
  → Transformation → StreamGraphGenerator → JobGraph
```

**验收标准**：能在不看书的情况下，向同事解释每条链路中每个类的职责，并指出至少一个对应配置键或 Web UI 现象。

## 最佳实践 / 进阶技巧

| 主题 | 建议 |
| --- | --- |
| 阅读顺序 | 先 API 入口与接口，再核心实现；先主干流程，再异常分支 |
| 版本锁定 | 笔记记录 Flink 版本与 commit；2.x 重构较多（ExecNode、RocksDB 模块、ForSt） |
| 结合测试 | 阅读对应模块的单元测试，学习如何构造对象与验证行为 |
| 断点调试 | 在 IDE 中运行 `java-labs` 的 MiniCluster 作业，在关键类打断点观察调用栈 |
| 画图沉淀 | 每读完一条链路就画一张时序图或流程图，并标注配置键与指标 |
| 对照文档与 FLIP | 源码与官方文档（Checkpointing、State Backends、Memory Setup、Metrics）交叉验证；通过 FLIP 了解设计动机与演进 |
| 避免过度阅读 | 以问题驱动阅读：围绕“为什么反压”“为什么 Checkpoint 慢”“SQL 为什么这样执行”展开 |

## 常见坑与排查

| 现象 / 误区 | 说明与纠正 |
| --- | --- |
| 拿 1.x 的类名去 2.x 源码里找 | 2.x 有模块与包重构（如 RocksDB 状态后端、SQL 规划器），先看模块结构与官方文档 |
| 只读单个类不看调用链 | 类的行为依赖调用上下文，必须结合入口与上下游一起看 |
| 把注释或旧分支当现状 | 以检出分支的实际代码为准，注意 `@Deprecated` 与迁移说明 |
| 在 GitHub 主分支阅读却对照旧版本行为 | 不同版本行为可能变化，笔记中固定版本与 commit |
| 忽略配置键与源码的对应 | 例如 `execution.checkpointing.interval` 对应 `CheckpointCoordinator` 的调度，`taskmanager.memory.network.*` 对应 `NetworkBufferPool` 配置 |
| 只看源码不验证 | 用本地作业、Web UI、日志与指标验证理解，必要时加断点或日志 |
| 认为 CEP 只是循环匹配、SQL 直接生成 DataStream 代码 | CEP 基于 NFA 与共享缓冲（含 Watermark 与定时器超时）；SQL 先经 Calcite 解析、校验、优化与 ExecNode 翻译，最终才生成 `Transformation` |

## 本章小结

- Flink 源码按模块划分：`flink-core`、`flink-runtime`、`flink-streaming-java`、`flink-clients`、`flink-state-backends`、`flink-table`、`flink-cep`。
- 作业提交经历 **StreamGraph → JobGraph → ExecutionGraph**：`StreamExecutionEnvironment` / `StreamGraphGenerator` → `StreamingJobGraphGenerator` → `JobMaster` / `DefaultExecutionGraph`。
- 调度由 `Dispatcher`、`JobMaster`、`ResourceManager` / `SlotManager`、`SlotPool` 与 `DefaultScheduler` 协作；Task 由 `TaskManagerRunner` / `TaskExecutor` / `Task` / `StreamTask` 执行。
- 网络栈通过 `ResultPartition`、`SingleInputGate`、`NetworkBufferPool`、`LocalBufferPool` 与 credit-based 流控协作，是反压的底层机制。
- 内存由 `MemoryManager` 与 `MemorySegment` 管理，TaskManager 内存分为框架、Task、Managed、网络与 JVM 开销等区域。
- Checkpoint 由 `CheckpointCoordinator` 触发，经 `CheckpointBarrier`、`BarrierAligner`、`AbstractStreamOperator`、`SnapshotStrategy`、`OperatorSnapshotFutures` 与 `CheckpointStorage` 完成快照与确认。
- 状态后端包括 `HashMapStateBackend`、`EmbeddedRocksDBStateBackend` 与 `ForStStateBackend`，通过 `KeyedStateBackend` 与 `StateTable` 组织状态。
- SQL 编译经过 `CalciteParser`、`SqlValidator`、`Planner` / `FlinkPlannerImpl`、优化器与 `VolcanoPlanner`、`FlinkPhysicalRel` / `StreamPhysicalRel`、`ExecNode` 与 `Transformation` 生成。
- CEP 由 `NFACompiler` 把 `Pattern` 编译为 `NFA`，由 `CepOperator` 在 Keyed State 中驱动匹配、共享缓冲与超时处理。

## 自测题

1. **选择题**：DataStream 作业提交过程中，生成 `JobGraph` 的关键类是？
   A. `StreamGraphGenerator`　B. `StreamingJobGraphGenerator`　C. `DefaultExecutionGraphBuilder`　D. `DefaultScheduler`
2. **选择题**：负责在 JobMaster 中触发 Checkpoint 的类是？
   A. `CheckpointStorage`　B. `CheckpointCoordinator`　C. `BarrierAligner`　D. `CompletedCheckpointStore`
3. **简答题**：简述 `ResultPartition`、`SingleInputGate`、`NetworkBufferPool` 与 credit-based 流控的关系，并说明它如何导致反压。
4. **简答题**：Flink SQL 从 SQL 文本到 `Transformation` 主要经历哪些阶段？请至少列出五个阶段及对应类或组件。
5. **简答题**：比较 HashMap、EmbeddedRocksDB、ForSt 三种状态后端的实现与适用场景。
6. **画图题**：画出 Checkpoint 关键调用链（从 `CheckpointCoordinator` 触发到 `notifyCheckpointComplete`），标注至少三个关键类。

<details>
<summary>参考答案</summary>

1. **B**。`StreamGraphGenerator` 生成 StreamGraph，`StreamingJobGraphGenerator` 把 StreamGraph 转换为 JobGraph；`DefaultExecutionGraphBuilder` 在 JobMaster 侧构建 ExecutionGraph。
2. **B**。`CheckpointCoordinator` 负责定时触发 Checkpoint、收集确认并生成 `CompletedCheckpoint`。
3. 上游算子把数据写入 `ResultPartition`（含多个 `ResultSubpartition`），缓冲来自 `NetworkBufferPool` 经 `LocalBufferPool` 分配；下游 `SingleInputGate` 通过 `InputChannel` 读取数据。credit-based 流控下，下游根据可用缓冲向上游发放 credit，上游有 credit 才发送。当下游处理变慢、输入缓冲耗尽时不再发放 credit，上游 `ResultPartition` 缓冲写满，算子阻塞，反压逐级向上游传播直到 Source。
4. ① 解析：`TableEnvironmentImpl` 调用 `CalciteParser`（封装 Calcite `SqlParser`，语法扩展来自 `flink-sql-parser`）得到 SqlNode；② 校验：Calcite `SqlValidator` 结合 Catalog 与类型系统；③ 关系转换：`Planner` / `FlinkPlannerImpl` 转为 RelNode；④ 优化：Flink 优化器规则与 Calcite `VolcanoPlanner`；⑤ 物理计划：`FlinkPhysicalRel` / `StreamPhysicalRel`；⑥ 执行计划：`ExecNode` / `ExecGraph` 翻译为 `Transformation`；⑦ 图生成：`StreamGraphGenerator` 生成 StreamGraph，再由 `StreamingJobGraphGenerator` 生成 JobGraph。
5. HashMapStateBackend 使用 `HeapKeyedStateBackend` 把状态放在 JVM 堆，读写快但受堆内存与 GC 限制，适合小状态；EmbeddedRocksDBStateBackend 基于本地 RocksDB（`RocksDBKeyedStateBackend`），支持大状态与增量 Checkpoint，受磁盘 IO 影响；ForStStateBackend 基于 ForSt 存算分离架构，面向云原生与大状态场景。三者都通过 `KeyedStateBackend` 与 `StateTable` 抽象组织键控状态。
6. 参考调用链：`CheckpointCoordinator.triggerCheckpoint()` → `StreamTask` 注入/接收 `CheckpointBarrier` → `CheckpointedInputGate` / `BarrierAligner` 对齐 → `AbstractStreamOperator.snapshotState()` → `SnapshotStrategy` / `StateBackend` 生成 `OperatorSnapshotFutures` 并写入 `CheckpointStorage` → Task 通过 `CheckpointResponder` 上报确认 → `CheckpointCoordinator` 生成 `CompletedCheckpoint` 并保存到 `CompletedCheckpointStore` → 回调 `CheckpointListener.notifyCheckpointComplete()`。

</details>

## 官方参考

- Flink 2.3 文档 · 部署概览：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/deployment/overview/>
- Flink 2.3 文档 · Checkpointing：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/ops/checkpointing/>
- Flink 2.3 文档 · 状态后端：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/ops/state/state_backends/>
- Flink 2.3 文档 · 内存配置：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/deployment/memory/mem_setup/>
- Apache Flink 源码仓库：<https://github.com/apache/flink>
- Flink Improvement Proposals（FLIP）：<https://cwiki.apache.org/confluence/display/FLINK/Flink+Improvement+Proposals>
