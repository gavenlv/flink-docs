# 第 02 章 架构与核心概念

> 所属阶段：阶段一 · 入门筑基 ｜ 难度：⭐⭐ ｜ 前置章节：[第 01 章 认识 Apache Flink](../01-overview/README.md) ｜ 下一章：[第 03 章 环境搭建与快速上手](../03-quickstart/README.md)

## 学习目标

学完本章，你将能够：

- 说明 Client、JobManager、TaskManager 三类角色的职责与协作方式
- 说清 StreamGraph、JobGraph、ExecutionGraph 的关系，以及作业从提交到运行的完整链路
- 区分并行度、Slot、Task、Subtask，并解释 Slot Sharing 的作用
- 说明算子链（Operator Chain）的形成条件，以及 Forward / Hash / Rescale / Broadcast / Global 五种数据交换策略
- 描述 Flink 的内存模型与线程模型，读懂 `jobmanager.memory.process.size`、`taskmanager.memory.process.size` 等配置
- 在 Web UI 中观察 WordCount 作业的拓扑、并行度与 Slot 使用，并验证 `env.setParallelism` 与算子级 `setParallelism` 的差异

## 本章导读

第 01 章回答了“为什么需要 Flink”，本章回答“Flink 是怎么跑起来的”。当你在第 03 章提交第一个作业时，Web UI 上会出现一个个方框、连线上的数字、Slot 使用率——这些背后就是本章要讲的架构：Client 把代码变成作业图，JobManager 负责调度与协调，TaskManager 提供 Slot 执行一个个 Task，算子之间按照不同策略交换数据。

理解这些概念的价值在于：以后遇到“作业为什么一直等待资源”“并行度改了为什么不生效”“算子为什么没有链在一起”“TaskManager 为什么 OOM”等问题，你都能直接定位到本章的某个机制。

```mermaid
flowchart LR
    subgraph ClientSide["Client 进程"]
        C["客户端程序<br/>（flink run / sql-client / Java 程序）"]
    end
    subgraph JM["JobManager 进程"]
        D["Dispatcher<br/>接收提交、启动 JobMaster"]
        RM["ResourceManager<br/>申请与释放 Slot"]
        JMaster["JobMaster<br/>单作业调度、Checkpoint 协调"]
        D --> JMaster
        JMaster --> RM
    end
    subgraph TM["TaskManager 进程（可多个）"]
        Slot1["Slot 1"]
        Slot2["Slot 2"]
        Slot3["Slot 3"]
        Slot4["Slot 4"]
    end
    C -->|"提交 JobGraph"| D
    RM -->|"分配 Slot"| TM
    JMaster -->|"部署并调度 Task"| TM
```

## 一、核心概念

### 1. 三类角色：Client、JobManager、TaskManager

| 角色 | 进程 | 核心职责 | 不负责什么 |
| --- | --- | --- | --- |
| Client | 独立进程（CLI、SQL Client、你的 Java main） | 把用户代码转换为作业图（StreamGraph → JobGraph），提交给集群，可选择等待作业结果 | 不参与实际计算；提交完成后可以退出 |
| JobManager | 集群主节点（JVM 进程） | 接收作业、申请资源、调度 Task、协调 Checkpoint、处理故障恢复 | 不处理业务数据 |
| TaskManager | 工作节点（JVM 进程，可多个） | 提供 Task Slot、执行 Task、缓存并交换数据、向 JobManager 汇报状态与心跳 | 不负责全局调度 |

JobManager 内部由三个组件协作：

- **Dispatcher**：接收作业提交请求，为每个作业启动一个 JobMaster，并提供 Web UI / REST 接口；
- **ResourceManager**：负责 Slot 的申请、分配与回收。Standalone 部署下管理固定数量的 Slot，Kubernetes / YARN 下可动态申请与释放；
- **JobMaster**：每个作业一个，负责该作业的调度、Task 部署、Checkpoint 协调与故障恢复。

> **版本提示**：Flink 2.x 已移除 per-job 部署模式，生产上使用 Session 模式或 Application 模式（第 14 章）。本地 Docker 环境启动的是 Session 集群：一个 JobManager 管理多个提交的作业。

### 2. StreamGraph、JobGraph 与 ExecutionGraph

作业提交不是“把代码发给集群直接跑”，而是经过多轮图转换：

| 图 | 生成位置 | 内容 | 作用 |
| --- | --- | --- | --- |
| StreamGraph | Client | 按用户代码的算子调用顺序生成的逻辑数据流图 | 描述“做什么” |
| JobGraph | Client | 把可链在一起的算子合并为 JobVertex，形成提交给集群的图 | 描述“怎么合并执行” |
| ExecutionGraph | JobMaster | 按并行度展开为 ExecutionJobVertex、ExecutionVertex、Execution 等，并关联 IntermediateResultPartition | 描述“每个并行子任务如何调度与恢复” |

```mermaid
flowchart LR
    Code["用户代码<br/>env.execute()"] --> SG["StreamGraph<br/>逻辑算子 DAG"]
    SG -->|"算子链优化"| JG["JobGraph<br/>JobVertex + 边"]
    JG -->|"提交"| JM["JobMaster<br/>并行化"]
    JM --> EG["ExecutionGraph<br/>ExecutionVertex / Execution"]
    EG -->|"调度到 Slot"| Task["Task 实例<br/>在 TaskManager 线程中运行"]
```

JobGraph 中的每个 JobVertex 对应一个算子链，ExecutionGraph 会把每个 JobVertex 按并行度拆成多个 ExecutionVertex，每个 ExecutionVertex 的一次运行尝试称为一个 Execution。作业的故障恢复就是以 Execution / ExecutionVertex 为粒度重新调度。

### 3. 并行度、Slot、Task 与 Subtask

| 概念 | 含义 | 举例（WordCount 并行度为 4） |
| --- | --- | --- |
| Operator（算子） | 一个逻辑处理步骤，如 `flatMap`、`keyBy`、`sum` | 4 个逻辑算子 |
| Parallelism（并行度） | 一个算子同时运行的实例数 | 每个算子 4 个实例 |
| Subtask（子任务） | 算子的一个并行实例 | `flatMap` 有 4 个 Subtask |
| Task | TaskManager 中执行 Subtask 的基本单位（一个 Subtask 对应一个 Task） | 共 16 个 Task（4 算子 × 4 并行度） |
| Slot（任务槽） | TaskManager 上的资源切片，是 Task 调度的最小资源单位 | TaskManager 配置了 4 个 Slot |

**Slot Sharing（槽位共享）**：同一个作业的不同算子的 Subtask 可以共享同一个 Slot。默认所有算子属于同一个 Slot Sharing Group（`default`），因此一个作业所需的 Slot 数等于其所有算子中的**最大并行度**，而不是所有算子并行度之和。

```mermaid
flowchart TB
    subgraph TM1["TaskManager（4 个 Slot，2 GB 内存）"]
        subgraph S1["Slot 1"]
            A1["flatMap[0]"] --> A2["map[0]"] --> A3["sum[0]"] --> A4["print[0]"]
        end
        subgraph S2["Slot 2"]
            B1["flatMap[1]"] --> B2["map[1]"] --> B3["sum[1]"] --> B4["print[1]"]
        end
        subgraph S3["Slot 3"]
            C1["flatMap[2]"] --> C2["map[2]"] --> C3["sum[2]"] --> C4["print[2]"]
        end
        subgraph S4["Slot 4"]
            D1["flatMap[3]"] --> D2["map[3]"] --> D3["sum[3]"] --> D4["print[3]"]
        end
    end
```

> 注意：Slot 只是内存等资源的划分单位，**不做 CPU 隔离**。同一个 TaskManager 上的所有 Slot 共享该 JVM 的 CPU 与进程级资源。

并行度可以在四个层级设置，优先级从高到低为：

| 层级 | 设置方式 | 说明 |
| --- | --- | --- |
| 算子级 | `map(...).setParallelism(2)` | 只影响该算子，最灵活 |
| 执行环境级 | `env.setParallelism(4)` | 影响作业中未单独设置的算子 |
| 客户端级 | 提交时指定（如 `flink run -p 4`） | 覆盖环境默认值，代码中显式设置的并行度优先 |
| 集群级 | 配置 `parallelism.default` | 全局默认值，未设置时生效 |

### 4. 算子链（Operator Chain）

在满足条件的两个算子之间，Flink 会把它们合并到同一个 Task 中执行，避免序列化与网络传输，这就是算子链。合并需要同时满足：

- 并行度相同；
- 属于同一个 Slot Sharing Group；
- 上游到下游是 Forward 连接（一对一，不经过 `keyBy`、`rebalance` 等重分区）；
- 算子本身允许链在一起（例如 Source 默认与下游同并行度的 Forward 算子可链）。

以第 03 章的 WordCount 为例：`fromData → flatMap → map` 之间是 Forward 且并行度一致，可以链成一个 Task；`keyBy` 触发 Hash 重分区，必然断开算子链；`keyBy → sum → print` 中 `sum` 与 `print` 之间是 Forward，可以链在一起。因此 Web UI 上通常看到两个方框，而不是五个。

需要干预时可以使用：

- `.startNewChain()`：从该算子开始新链；
- `.disableChaining()`：禁止该算子与上下游链在一起；
- `.slotSharingGroup("group")`：为算子指定独立的 Slot Sharing Group，实现资源隔离。

### 5. 数据交换策略

算子之间的数据传递方式称为数据交换策略（Data Exchange Strategy），决定了上下游 Subtask 之间的对应关系：

| 策略 | 典型触发 | 映射方式 | 是否跨网络 | 典型场景 |
| --- | --- | --- | --- | --- |
| Forward | 并行度相同的一对一连接 | 上游第 i 个 Subtask 发给下游第 i 个 | 同链内不经过网络 | 同并行度的 `map` / `filter` |
| Hash（Key-based） | `keyBy(...)` | 按 key 哈希取模，相同 key 进入同一 Subtask | 是 | 按键聚合、按键窗口 |
| Rescale | `rescale()` | 上下游 Subtask 按子集本地轮询分配 | 尽量本地，必要时跨网络 | 负载均衡且减少网络开销 |
| Broadcast | `broadcast()` | 每条记录复制给下游所有 Subtask | 是 | 小表广播、规则下发 |
| Global | `global()` | 所有数据发往下游同一个 Subtask（下游并行度为 1） | 是 | 全局汇总、全局排序 |

> 补充：`rebalance()` 是全局轮询分配，用于缓解数据倾斜；`partitionCustom()` 可以自定义分区器。`keyBy` 是 Hash 策略最常见的使用方式，也是“相同 key 一定会到同一个 Subtask”的保证来源。

```mermaid
flowchart LR
    subgraph Up["上游（并行度 2）"]
        U1["Subtask 0"]
        U2["Subtask 1"]
    end
    subgraph Down["下游（并行度 4）"]
        D0["Subtask 0"]
        D1["Subtask 1"]
        D2["Subtask 2"]
        D3["Subtask 3"]
    end
    U1 -->|"Forward"| D0
    U2 -->|"Forward"| D1
    U1 -.->|"Hash / Rescale"| D2
    U2 -.->|"Hash / Rescale"| D3
    U1 ==>|"Broadcast"| D0
    U1 ==>|"Broadcast"| D3
```

### 6. 内存模型

Flink 的 JobManager 与 TaskManager 都是 JVM 进程，2.x 使用统一的进程内存模型，通过配置项控制各内存区域大小。本地实验环境在 [docker-compose.yml](../docker/docker-compose.yml) 中通过 `FLINK_PROPERTIES` 注入（等价于 `config.yaml` 中的配置）：

| 配置项 | 本地实验值 | 作用 |
| --- | --- | --- |
| `jobmanager.memory.process.size` | `1600m` | JobManager 进程总内存（含 JVM 开销） |
| `taskmanager.memory.process.size` | `2048m` | TaskManager 进程总内存（含 JVM 开销） |
| `taskmanager.numberOfTaskSlots` | `4` | 每个 TaskManager 提供的 Slot 数量 |

**TaskManager 内存区域**（从进程总内存向下拆分）：

| 区域 | 用途 | 相关配置 |
| --- | --- | --- |
| Task Heap | 用户代码对象、算子堆内数据结构 | `taskmanager.memory.task.heap.size`（默认由总内存推导） |
| Framework Heap | Flink 框架自身堆内存 | `taskmanager.memory.framework.heap.size` |
| Framework Off-heap | Flink 框架堆外内存 | `taskmanager.memory.framework.off-heap.size` |
| Task Off-heap | 用户代码堆外内存 | `taskmanager.memory.task.off-heap.size` |
| Managed Memory | 批处理排序、缓存、RocksDB 状态后端等托管内存 | `taskmanager.memory.managed.size` / `taskmanager.memory.managed.fraction` |
| Network Memory | 网络缓冲区，用于算子间数据交换 | `taskmanager.memory.network.min` / `max` |
| JVM Metaspace / Overhead | 类元数据、线程栈、JVM 自身开销 | `taskmanager.memory.jvm-metaspace.size`、`taskmanager.memory.jvm-overhead.*` |

**JobManager 内存区域**相对简单：由 JVM Heap（Framework Heap + Task Heap，JobManager 通常只有框架堆）、Off-heap（Framework Off-heap + Task Off-heap）、JVM Metaspace 与 JVM Overhead 组成。实际配置时通常只需设置 `jobmanager.memory.process.size` 与 `taskmanager.memory.process.size`，其余区域由 Flink 按默认比例推导。

> **版本提示**：Flink 2.x 使用 `config.yaml` 取代 1.x 的 `flink-conf.yaml`。状态后端与重启策略同样通过配置项设置：`state.backend.type`（`hashmap` / `rocksdb` / `forst`）、`restart-strategy.type` 等，不再使用 1.x 的 `env.setStateBackend(...)` 与 `RestartStrategies`。

### 7. 线程模型

- **Client**：运行用户 `main` 方法的独立 JVM 进程（提交到集群后即可退出；本地 IDE 运行时同时充当 MiniCluster）。
- **JobManager**：一个 JVM 进程，内部由多个线程分别处理 RPC、调度、Checkpoint 协调、REST 请求等。
- **TaskManager**：一个 JVM 进程，多个 Task 以线程方式并发运行；Slot 只是资源的逻辑划分，不是独立进程，也不绑定固定线程。
- **算子线程模型**：每个 Task 的算子链在一个任务线程中串行处理记录；Flink 采用基于邮箱（Mailbox）的执行模型，把数据记录、Watermark、定时器、Checkpoint 屏障等作为事件依次交给算子处理，从而在单线程内安全访问状态，避免锁竞争。

### 8. 作业生命周期

一个作业从提交到结束会经历明确的状态迁移，在 Web UI 作业详情页可以看到当前状态：

```mermaid
stateDiagram-v2
    [*] --> INITIALIZING
    INITIALIZING --> CREATED
    CREATED --> RUNNING: 资源就绪并部署 Task
    RUNNING --> FINISHED: 有界数据处理完成
    RUNNING --> FAILING: 某个 Task 失败
    FAILING --> RESTARTING: 触发重启策略
    RESTARTING --> RUNNING: 重新调度成功
    FAILING --> FAILED: 不再重启或重启耗尽
    RUNNING --> CANCELLING: 用户 cancel
    CANCELLING --> CANCELED
    FINISHED --> [*]
    FAILED --> [*]
    CANCELED --> [*]
```

## 二、原理深入

### 1. 作业提交到执行的完整链路

1. 用户执行 `flink run` 或 `sql-client.sh -f`，Client 解析代码/ SQL，生成 StreamGraph；
2. Client 进行算子链优化，得到 JobGraph，通过 REST/RPC 提交给 Dispatcher；
3. Dispatcher 为该作业启动 JobMaster；
4. JobMaster 向 ResourceManager 申请 Slot，ResourceManager 从已注册的 TaskManager 中分配可用 Slot；
5. JobMaster 把 ExecutionGraph 中的 Task 部署到对应 TaskManager 的 Slot 上；
6. TaskManager 启动 Task 线程，算子开始处理数据，Task 之间通过网络栈交换数据；
7. JobMaster 定期触发 Checkpoint，收集 Task 状态与确认信息；Task 失败时根据重启策略重新调度受影响的 Execution。

### 2. 故障恢复与并行度、Slot 的关系

- 故障恢复的最小单位是 Execution（某个 Subtask 的一次运行尝试），JobMaster 会尽量只重启受影响的 Region（流水线区域故障恢复），而不是整个作业；
- 重启策略通过配置项 `restart-strategy.type`（如 `fixed-delay`、`exponential-delay`、`no-restart`）及对应参数设置，第 08 章会结合 Checkpoint 详细实验；
- 作业可调度的前提是集群有足够的 Slot。以本地环境为例：1 个 TaskManager × 4 个 Slot，默认 Slot Sharing 下最多支持最大并行度为 4 的作业；如果并行度设为 5，作业将无法获得足够的 Slot 而无法进入 RUNNING 状态。

### 3. 为什么需要算子链与 Slot Sharing

- **算子链**减少了线程切换、序列化反序列化和网络传输开销，是 Flink 高吞吐的重要原因；
- **Slot Sharing** 让一个作业的多个算子共享 Slot，避免“Source 占满 Slot、下游算子无 Slot 可用”的情况；同时不同作业之间默认不共享 Slot，保证作业间资源隔离。

## 三、动手实验

以下实验复用第 03 章的 Docker 集群与 `ch03.WordCountJob`，请先确保已按 [03-quickstart/README.md](../03-quickstart/README.md) 启动环境。

### 实验 1：在 Web UI 观察 WordCount 作业的拓扑、并行度与 Slot

**目的**：把本章的 JobGraph、算子链、并行度、Slot Sharing 与真实作业对应起来。

**运行命令**：

```bash
cd java-labs
mvn -q clean package -DskipTests

cd ../docker
docker compose exec jobmanager ./bin/flink run \
  -c com.flinkdocs.ch03.WordCountJob \
  /opt/flink/java-labs/target/flink-labs-1.0.0.jar
```

**代码路径**：[WordCountJob.java](../java-labs/src/main/java/com/flinkdocs/ch03/WordCountJob.java)（`env.setParallelism(1)`，数据源为 `env.fromData(...)`，算子为 `flatMap → map → keyBy → sum → print`）。

**观察步骤与预期结果**：

1. 打开 <http://localhost:8081>，进入 **Completed Jobs**（有界数据源执行很快，作业通常直接出现在 Completed Jobs），点击 `WordCountJob`；
2. **Overview** 页的拓扑图：`flatMap`、`map` 等 Forward 连接的算子合并为一个方框，`keyBy` 之后的 `sum`、`print` 合并为另一个方框，中间由重分区边连接；每个方框内的数字为并行度 `1`；
3. **Overview** 页顶部可看到 `Task Slots` 使用情况：作业只用 1 个 Slot（最大并行度为 1），集群还有 3 个空闲 Slot；
4. 在 **Task Managers** 页可以看到 `flink-taskmanager` 提供 4 个 Slot；
5. 查看输出：`docker compose logs taskmanager | grep 'wordcount>'`，可以看到 `(hello,3)`、`(flink,3)`、`(world,1)`、`(streaming,1)`。

> 提示：如果想在 Running Jobs 里观察常驻作业，可以在 SQL Client 中运行一个流式 `datagen → print` 脚本，或完成第 04 章后再回来观察并行度更高的作业。

### 实验 2：对比 `env.setParallelism` 与算子级 `setParallelism`

**目的**：验证并行度层级与算子链的变化。请在你自己的实验副本中临时修改 `WordCountJob.java`（实验结束后还原，不要提交改动）。

**改动 A：执行环境级并行度改为 4**

将 `WordCountJob.java` 中的 `env.setParallelism(1);` 改为 `env.setParallelism(4);`，然后重新打包并提交：

```bash
cd java-labs
mvn -q clean package -DskipTests

cd ../docker
docker compose exec jobmanager ./bin/flink run \
  -c com.flinkdocs.ch03.WordCountJob \
  /opt/flink/java-labs/target/flink-labs-1.0.0.jar
```

预期结果：

- Web UI 拓扑中，`flatMap`、`map`、`sum`、`print` 等算子的并行度均变为 `4`；
- 集群 Slot 使用变为 `4 / 4`：4 个算子各 4 个 Subtask，共 16 个 Task，但因为 Slot Sharing，只占用 4 个 Slot（每个 Slot 承载一条完整流水线的 4 个 Subtask）；
- `fromData` 这类内存集合数据源不可并行切分，源算子通常仍只显示 1 个并行实例，可通过 Web UI 拓扑图确认。

**改动 B：只给单个算子设置并行度**

在改动 A 的基础上，给 `map` 单独设置并行度为 2（写在 `.returns(Types.TUPLE(Types.STRING, Types.INT))` 之后）：

```java
        .map(word -> Tuple2.of(word, 1))
        .returns(Types.TUPLE(Types.STRING, Types.INT))
        .setParallelism(2)
        .keyBy(value -> value.f0)
        .sum(1);
```

重新打包并提交后，在 Web UI 中观察：

- `map` 方框的并行度显示为 `2`，其余算子仍为 `4`；
- `flatMap`（并行度 4）到 `map`（并行度 2）之间并行度不同，不再是 Forward，无法链在一起，拓扑中会出现新的数据交换边；
- 作业整体仍然只需要 4 个 Slot（最大并行度仍为 4）。

> **进阶观察**：如果把 `env.setParallelism` 改为 5，集群只有 4 个 Slot，作业将因资源不足无法进入 RUNNING；这正说明“作业所需 Slot 数 = 最大并行度（默认 Slot Sharing 下）”。观察完成后请还原代码或删除临时修改。

## 四、最佳实践 / 进阶技巧

- **先算 Slot 再定并行度**：作业所需 Slot 数等于最大并行度（默认共享组），集群总 Slot 数 = TaskManager 数量 × `taskmanager.numberOfTaskSlots`；并行度不要超过总 Slot 数。
- **Source 并行度受分区数约束**：Kafka Source 的并行度不要超过主题分区数，否则多余 Subtask 空闲（第 10 章）。
- **善用算子链观察与干预**：通过 Web UI 确认链是否符合预期；调试时临时 `.disableChaining()` 或 `.startNewChain()` 定位算子耗时，生产环境给关键算子设置 `.name()` 与 `.uid()` 便于监控与 Savepoint 恢复。
- **内存配置从进程总内存入手**：优先设置 `taskmanager.memory.process.size` 与 `jobmanager.memory.process.size`，为容器预留 JVM 开销；不要机械地把 `taskmanager.memory.process.size` 调到小于托管内存与网络内存之和。
- **按 2.x 方式配置状态后端与重启策略**：使用 `Configuration` 或 `config.yaml`（`state.backend.type`、`restart-strategy.type`），而不是 1.x 的 `env.setStateBackend`、`RestartStrategies`。
- **Slot 不是 CPU 隔离**：一个 TaskManager 内多个 Slot 共享 CPU，CPU 密集型作业需要结合监控调整 TaskManager 规格与 Slot 数。

## 五、常见坑与排查

| 现象 | 原因与处理 |
| --- | --- |
| 作业提交后长时间停留在 CREATED 或无法运行 | 集群空闲 Slot 不足：检查 Web UI Overview 的 `Task Slots` 与 `Available Task Slots`；减少并行度、取消其他作业或增加 TaskManager / Slot 数 |
| 修改了并行度但 Web UI 某算子仍显示 1 | 该算子单独设置了 `.setParallelism(...)`；或 `fromData` 等不可并行数据源本身只有 1 个实例；按优先级检查算子级、环境级、客户端级设置 |
| 两个 Forward 算子没有链在一起 | 检查并行度是否相同、是否属于同一 Slot Sharing Group、是否调用了 `startNewChain` / `disableChaining`；`keyBy` 等重分区操作必然断链 |
| 作业拓扑中某个算子并行度很高但吞吐上不去 | 检查数据倾斜或 Source 分区数限制；`keyBy` 后热点 key 会集中到单个 Subtask，第 12 章会讲加盐等治理手段 |
| 修改 `docker-compose.yml` 中的内存配置不生效 | 修改后需要重新执行 `docker compose up -d` 让容器重建；确认配置写在对应服务的 `FLINK_PROPERTIES` 下 |
| TaskManager 或 JobManager 容器被 OOM Kill | `taskmanager.memory.process.size` / `jobmanager.memory.process.size` 小于实际需求；调大容器内存限制或降低单 TM 内存与 Slot 数 |
| 看到旧教程中的 `flink-conf.yaml` 配置无处可放 | 2.x 配置为 `config.yaml`；在 Docker 环境通过 `FLINK_PROPERTIES` 注入，在 `flink run` 中可用 `-D` 传递动态配置 |

## 六、本章小结

- Flink 集群由 Client、JobManager、TaskManager 组成：Client 生成并提交 JobGraph，JobManager 负责调度与协调，TaskManager 提供 Slot 执行 Task。
- 作业图经历 StreamGraph → JobGraph → ExecutionGraph 的转换，ExecutionGraph 按并行度展开，是调度与故障恢复的依据。
- Slot 是 TaskManager 的资源切片，默认 Slot Sharing 下作业所需 Slot 数等于最大并行度；并行度优先级为算子级 > 环境级 > 客户端级 > 集群级。
- 满足并行度相同、同一 Slot Sharing Group、Forward 连接的算子会被链在一起；`keyBy` 触发 Hash 交换并断开算子链。
- 数据交换策略包括 Forward、Hash、Rescale、Broadcast、Global；TaskManager 是 JVM 进程，Task 以线程运行，Slot 不做 CPU 隔离。
- 内存通过 `jobmanager.memory.process.size`、`taskmanager.memory.process.size` 等配置控制；2.x 使用 `config.yaml` 与 `state.backend.type`、`restart-strategy.type` 等配置项。

## 七、自测题

1. **选择题**：在一个作业运行期间，负责该作业调度、Task 部署与 Checkpoint 协调的是哪个组件？
   A. Dispatcher　B. ResourceManager　C. JobMaster　D. TaskManager
2. **选择题**：`keyBy` 之后的数据交换策略属于哪一种？
   A. Forward　B. Hash　C. Broadcast　D. Global
3. **简答题**：简述 JobGraph 与 ExecutionGraph 的区别，以及它们在作业生命周期中的作用。
4. **简答题**：什么是 Slot Sharing？它如何影响一个作业所需的 Slot 数量？
5. **操作题**：一个 TaskManager 配置了 4 个 Slot，提交一个最大并行度为 4、包含 4 个算子的 WordCount 作业，共会启动多少个 Subtask？占用几个 Slot？如果并行度改成 6 会发生什么？
6. **简答题**：算子链的形成需要满足哪些条件？为什么 `keyBy` 会打断算子链？

<details>
<summary>参考答案</summary>

1. **C**。JobMaster 为每个作业单独创建，负责调度、Task 部署、Checkpoint 协调与故障恢复；Dispatcher 负责接收提交并启动 JobMaster，ResourceManager 负责 Slot 管理。
2. **B**。`keyBy` 按 key 的哈希值对下游并行度取模，保证相同 key 进入同一个 Subtask。
3. JobGraph 由 Client 生成，是把可链算子合并为 JobVertex 后的提交图；ExecutionGraph 由 JobMaster 根据 JobGraph 与并行度展开生成，包含 ExecutionJobVertex、ExecutionVertex、Execution 等运行时调度对象，用于部署 Task、跟踪状态和执行故障恢复。
4. Slot Sharing 指同一个作业的不同算子的 Subtask 可以共享同一个 Slot（默认都在 `default` 共享组）。因此作业所需 Slot 数等于所有算子中的最大并行度，而不是各算子并行度之和；不同作业之间默认不共享 Slot。
5. 共启动 4 个算子 × 4 并行度 = 16 个 Subtask（Task），由于 Slot Sharing 只占用 4 个 Slot。并行度改为 6 后需要 6 个 Slot，而集群只有 4 个，作业因资源不足无法进入 RUNNING，需要增加 TaskManager/Slot 或降低并行度。
6. 条件：上下游并行度相同、属于同一个 Slot Sharing Group、数据交换为 Forward（一对一）、算子本身允许链在一起。`keyBy` 会触发 Hash 重分区，数据需要按 key 重新分发，无法在同一线程内一对一传递，因此必然打断算子链。

</details>

## 八、官方参考

- Flink 2.3 文档 · Flink 架构：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/concepts/flink-architecture/>
- Flink 2.3 文档 · 作业调度与部署：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/internals/job_scheduling/>
- Flink 2.3 文档 · 内存配置：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/deployment/memory/mem_setup/>
- Flink 2.3 文档 · 配置参数：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/deployment/config/>
- Flink 2.3 文档 · DataStream 算子与任务链：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/datastream/operators/overview/>
