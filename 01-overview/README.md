# 第 01 章 认识 Apache Flink

> 所属阶段：阶段一 · 入门筑基 ｜ 难度：⭐ ｜ 前置章节：无（本章是课程起点，下一章：[第 02 章 架构与核心概念](../02-architecture/README.md)）

## 学习目标

学完本章，你将能够：

- 用自己的话说清批处理、流处理与流批一体的区别及适用场景
- 列出 Flink 的 5 项核心能力（低延迟、Exactly-Once、事件时间、有状态、高可用）并各举一个业务例子
- 说出 Flink 的 5 类典型应用场景：实时数仓、实时风控、监控告警、CDC 入湖、实时大屏
- 了解 Flink 从 1.x 到 2.x 的关键演进，记住 2.x 移除与新增的主要特性
- 说明 Kafka、Flink CDC、Paimon、Iceberg、Kubernetes Operator 在 Flink 生态中的定位
- 根据本课程的学习地图与验收标准，规划自己的学习路线

## 本章导读

在传统的数据处理里，我们习惯“先把数据攒起来，再定时算一次”：凌晨跑一个 Hive 或 Spark 批作业，第二天早上看昨天的报表。但越来越多的业务等不到第二天：支付风控要在毫秒级拦住可疑交易，推荐系统要在用户点击的瞬间更新特征，运营大屏要实时显示成交额，业务数据库的每一次变更都要同步到数据湖。

这些场景的共同点是：**数据源源不断产生（无界），业务希望尽快看到结果（低延迟），而且要算得准（不丢不重）**。Apache Flink 正是为这类场景而生的分布式流处理引擎。本章不写代码，先把“为什么需要 Flink、Flink 能做什么、Flink 2.x 长什么样、这门课怎么学”四个问题讲清楚，为后续所有章节建立心智地图。

```mermaid
flowchart LR
    subgraph Batch["批处理（有界数据）"]
        B1["收集数据<br/>（文件 / 表）"] --> B2["定时调度<br/>（小时 / 天）"] --> B3["批量计算<br/>（分钟级延迟）"] --> B4["结果表"]
    end
    subgraph Stream["流处理（无界数据）"]
        S1["数据持续产生<br/>（日志 / 订单 / CDC）"] --> S2["常驻作业"] --> S3["逐条 / 微批计算<br/>（毫秒~秒级延迟）"] --> S4["持续更新结果"]
    end
```

## 一、核心概念

### 1. 批处理、流处理与流批一体

| 维度 | 批处理 | 流处理 |
| --- | --- | --- |
| 数据特征 | 有界（Bounded），数据已经落盘、有明确起止 | 无界（Unbounded），数据持续到达、没有终点 |
| 计算触发 | 定时调度或手动触发 | 作业常驻，数据到达即计算 |
| 时效 | 分钟到小时级 | 毫秒到秒级 |
| 结果形态 | 一次产出最终结果 | 持续输出新增或更新结果 |
| 典型代表 | Hive、Spark Batch、MapReduce | Flink、Kafka Streams、Spark Structured Streaming |
| 容错关注点 | 重跑即可 | 不丢不重、状态一致、故障自动恢复 |

**流批一体（Unified Batch and Streaming）** 指的是：用同一套 API、同一套 SQL 语义、同一个执行引擎同时处理有界数据和无界数据，而不是维护两套代码、两个集群。Flink 的流批一体体现在三个层面：

- **API 一体**：DataStream API 与 Table API / SQL 同时支持流模式与批模式，通过执行模式（`streaming` / `batch`）切换；
- **语义一体**：批处理被视为“有界流”的特例，窗口、聚合、Join 的语义保持一致；
- **引擎一体**：同一套运行时，批模式在 2.x 中还引入了自适应批执行（Adaptive Batch Execution）来优化执行计划。

> **版本提示**：Flink 2.0 起移除了 DataSet API，批处理统一通过 DataStream API 的批执行模式或 SQL 的 `batch` 模式完成。看到旧教程里的 `ExecutionEnvironment.getExecutionEnvironment()`（DataSet 版）请直接跳过。

### 2. Flink 的核心能力

| 能力 | 含义 | 解决什么问题 | 对应章节 |
| --- | --- | --- | --- |
| 低延迟与高吞吐 | 基于内存的流水线执行、算子链、网络栈优化 | 数据到达后毫秒到秒级可见 | 第 02、12 章 |
| Exactly-Once | Checkpoint + 两阶段提交，端到端精确一次 | 故障恢复后不丢数据、不重复计算 | 第 08 章 |
| 事件时间 | 按数据自身携带的时间计算，Watermark 推进时间 | 乱序、延迟数据下结果依然正确 | 第 06 章 |
| 有状态计算 | 算子可维护大规模状态，支持 HashMap / RocksDB / ForSt | 聚合、去重、Join、模式匹配都依赖状态 | 第 07 章 |
| 高可用 | JobManager 高可用、Savepoint、重启策略 | 生产环境单点故障自动恢复与平滑升级 | 第 08、14 章 |
| 流批一体 | 一套 API 与 SQL 覆盖流与批 | 降低开发与运维成本 | 第 04、05、09 章 |

```mermaid
flowchart TB
    subgraph API["API 层"]
        SQL["Flink SQL"]
        Table["Table API"]
        DS["DataStream API"]
    end
    subgraph Core["运行时内核"]
        RT["分布式流式运行时<br/>（事件时间 / 状态 / Checkpoint / 反压）"]
    end
    subgraph Eco["生态与集成"]
        Kafka["Kafka"]
        CDC["Flink CDC"]
        Lake["Paimon / Iceberg"]
        K8s["Kubernetes Operator"]
    end
    SQL --> RT
    Table --> RT
    DS --> RT
    Kafka <--> RT
    CDC --> RT
    RT --> Lake
    K8s -.-> RT
```

### 3. 典型应用场景

| 场景 | 业务问题 | 用到的关键能力 | 课程章节 |
| --- | --- | --- | --- |
| 实时数仓 | ODS → DWD → DWS → ADS 分层加工，报表从 T+1 变为秒级 | SQL、窗口聚合、Join、状态 | 第 05、06、09、18 章 |
| 实时风控 | 识别连续大额交易、异地登录等可疑行为并告警 | CEP、事件时间、状态 | 第 11 章 |
| 监控告警 | 对日志、指标流做实时统计并触发阈值告警 | 窗口聚合、Metrics、Prometheus | 第 06、13 章 |
| CDC 入湖 | 将 MySQL 等业务库的增删改实时同步到数据湖 | Flink CDC、Kafka、Paimon / Iceberg | 第 10 章 |
| 实时大屏 | 按分钟/品类统计成交额、订单量并实时刷新 | 窗口聚合、TopN、去重 | 第 06、09、18 章 |

### 4. 发展史与 Flink 2.x 关键变化

Flink 起源于柏林工业大学等机构的研究项目 **Stratosphere**，2014 年进入 Apache 孵化器，2015 年成为 Apache 顶级项目，2016 年发布 1.0 版本。此后 Flink 逐步成为流计算的事实标准；2025 年发布的 **Flink 2.0** 是一次较大的断代升级，本课程基线为 **Flink 2.3.1**（Scala 2.12 / Java 17）。

| 变化类型 | 具体内容 | 对学习者的影响 |
| --- | --- | --- |
| 移除/废弃旧 API | 移除 DataSet API、Scala DataStream API、Sink V1、`TableSource` / `TableSink`、`TableSchema` / `TableColumn` / `Types`；`SourceFunction` / `SinkFunction` 废弃并移入 legacy 包 | 旧教程中的 `addSource`、`addSink`、DataSet 写法不可用于新作业 |
| 移除部署模式 | per-job 部署模式 | 生产部署改用 Session / Application 模式，见第 14 章 |
| 运行时要求 | Java 11 移除，Java 17 为默认，支持 Java 21 | 本地实验与镜像统一使用 Java 17 |
| 配置体系 | 配置文件升级为 `config.yaml`，取代 `flink-conf.yaml` | 容器中通过 `FLINK_PROPERTIES` 注入配置，见 [docker/README.md](../docker/README.md) |
| 新增能力 | ForSt 存算分离状态后端、Materialized Table 物化表、`FROM_CHANGELOG` / `TO_CHANGELOG`（2.3）、自适应批执行 | 第 07、08、09、12 章会逐一展开 |

### 5. Flink 生态

| 组件 | 定位 | 与本课程的关系 |
| --- | --- | --- |
| Apache Kafka | 分布式消息队列，常作为 Flink 的 Source 与 Sink | 本地环境预置 Kafka 4.1.0，第 03、10 章使用 |
| Flink CDC | 基于 Debezium 的数据库变更捕获连接器 | 第 10 章介绍 CDC 入湖思路 |
| Apache Paimon | 流批一体的湖存储格式，支持实时更新与 Changelog | 第 10、18 章介绍实时入湖 |
| Apache Iceberg | 开放式数据湖表格式 | 第 10 章介绍湖仓集成 |
| Kubernetes Operator | 在 Kubernetes 上声明式管理 Flink 作业与集群 | 第 14 章部署与运维 |
| Kafka SQL 连接器 | Flink 与 Kafka 的 SQL 连接器 | 镜像预装 `5.1.0-2.3` 版本，第 05、10 章使用 |

### 6. 本课程学习地图

本课程共 19 章加附录，分为四个阶段，完整目标与验收标准见 [LEARNING-PATH.md](../LEARNING-PATH.md)，仓库总览见 [README.md](../README.md)。

| 阶段 | 章节 | 核心目标 | 阶段验收 |
| --- | --- | --- | --- |
| 阶段一 · 入门筑基 | 01 ~ 05 | 理解架构与核心概念，能独立提交 SQL 与 Java 作业 | 完成 WordCount、词频统计与第一条 Kafka 管道 |
| 阶段二 · 核心能力 | 06 ~ 10 | 掌握时间、窗口、状态、Checkpoint、Table API 与连接器 | 完成实时订单统计、维表关联、端到端 Exactly-Once 管道 |
| 阶段三 · 生产实战 | 11 ~ 16 | 掌握 CEP、调优、监控、部署、安全与排障 | 搭建监控面板，在 GKE 部署一套高可用集群 |
| 阶段四 · 专家进阶 | 17 ~ 19 | 理解内核原理，能设计生产级实时数仓 | 完成源码导读、架构设计与认证模拟考试（≥ 80 分） |

阶段一的推荐推进顺序：

```mermaid
flowchart LR
    C1["01 认识 Flink<br/>（本章）"] --> C2["02 架构与核心概念"] --> C3["03 环境搭建与快速上手"] --> C4["04 DataStream API 基础"] --> C5["05 Flink SQL 入门"]
    C5 --> C6["06 时间、Watermark 与窗口<br/>（阶段二起点）"]
```

## 二、原理深入

### 1. 流处理为什么难：三个核心挑战

流处理并不是“把批处理做得更快”，它要面对批处理里不存在的三个难题：

1. **时间与乱序**：数据在网络上传输、在各系统间流转，到达顺序与产生顺序往往不一致。如果按到达时间计算，结果会随网络抖动而变化。Flink 引入**事件时间（Event Time）**与 **Watermark**，用数据自身携带的时间戳推进计算进度，并容忍一定程度的迟到数据（第 06 章）。
2. **状态与一致性**：聚合、去重、Join 都需要“记住历史”。状态存在内存或磁盘里，机器随时可能故障。Flink 通过**分布式快照（Checkpoint）**把算子状态和输入位置一起保存，故障后从最近一次快照恢复，配合两阶段提交实现端到端 Exactly-Once（第 07、08 章）。
3. **吞吐与延迟的平衡**：上下游处理速度不一致时会产生反压（Backpressure）。Flink 采用基于信用的流控（Credit-based Flow Control）让反压逐级传递，并通过算子链、网络缓冲、MiniBatch 等手段在吞吐与延迟之间取舍（第 12 章）。

### 2. Flink 的设计哲学

- **状态是一等公民**：算子可以显式维护 keyed state / operator state，状态后端负责存储、序列化与快照；
- **事件驱动的流水线**：作业启动后常驻运行，数据逐条流过算子，而不是按批次落盘再调度；
- **快照式容错**：基于 Chandy-Lamport 思想的异步屏障快照，Checkpoint 过程不中断数据流；
- **批是流的特例**：有界流处理完即结束，因此批模式可以复用同一套运行时并做额外优化（如自适应批执行）。

理解这四点，后续看到并行度、Slot、Watermark、Checkpoint 等概念时，就不会觉得它们是一堆孤立的名词。

## 三、动手实验：无代码认知任务

本章不涉及代码实验，请在进入第 02 章之前完成以下三个任务，验收标准是能“用 3 句话向同事解释为什么实时计算需要 Flink”。

### 实验 1：建立阅读路线

按顺序浏览以下文件，了解课程结构与实验约定（均为仓库内真实文件）：

1. [README.md](../README.md)：课程定位、版本基线、快速开始与目录；
2. [LEARNING-PATH.md](../LEARNING-PATH.md)：四阶段路线与每章验收标准；
3. [03-quickstart/README.md](../03-quickstart/README.md)：预览第 03 章的 Docker 环境、Web UI、SQL Client 与第一个 Java 作业；
4. [docker/README.md](../docker/README.md)：本地集群组件、端口与常用命令；
5. [sql-labs/README.md](../sql-labs/README.md) 与 [java-labs/README.md](../java-labs/README.md)：SQL 脚本与 Java 实验清单。

### 实验 2：制作术语卡片

用自己的话为以下术语各写一句解释（不必精确，后续章节会不断修正）：

| 术语 | 提示问题 |
| --- | --- |
| 有界流 / 无界流 | 数据有没有终点？ |
| 事件时间 / 处理时间 | 按数据产生时间算，还是按机器处理时间算？ |
| 并行度 | 一个算子同时有多少个实例在跑？ |
| 状态 | 算子需要记住什么？ |
| Watermark | 如何判断“某个时间之前的数据都到齐了”？ |
| Checkpoint | 故障后从哪里恢复？ |
| Exactly-Once | 端到端“不丢不重”靠什么保证？ |
| 流批一体 | 一套代码如何同时跑流和批？ |

### 实验 3：三句话讲清 Flink 的价值

尝试写出你的答案，然后与下面的参考表述对照：

- 业务数据是持续产生的无界流，传统批处理只能定时重算，无法满足秒级时效；
- Flink 用事件时间、状态和 Checkpoint 解决了乱序、记忆和故障恢复三大难题，做到低延迟且 Exactly-Once；
- 同一套 SQL / DataStream API 同时覆盖流与批，让实时数仓、风控、CDC 入湖等场景共用一套技术栈。

## 四、最佳实践 / 进阶技巧

- **从场景倒推技术**：先问“业务要求的时效是秒级还是分钟级”“结果要求精确还是近似”，再决定是否使用 Flink 与选择哪种 API，不要为了用流计算而用流计算。
- **SQL 优先，DataStream 兜底**：绝大多数实时 ETL 与聚合用 Flink SQL 就能完成；只有复杂事件处理、细粒度状态操作或自定义连接器时才下沉到 DataStream。
- **先建立正确性心智，再追求性能**：事件时间、状态、Checkpoint 是流处理的根基，第 06~08 章务必按顺序学，不要跳到调优。
- **警惕过时资料**：网上大量 Flink 文章基于 1.x，看到 `DataSet`、`addSource`、`env.setStateBackend`、`flink-conf.yaml` 等写法时要意识到版本差异，以本课程与 Flink 2.3 官方文档为准。
- **边学边记实验笔记**：把每章的运行命令、预期输出、踩坑记录整理到自己的笔记里，第 16 章排障时会非常有用。

## 五、常见坑与排查

| 误区 / 现象 | 说明与建议 |
| --- | --- |
| 把 Flink 当成“更快的 Spark 批处理” | Flink 的核心优势是无界流上的低延迟、有状态与 Exactly-Once；离线批处理并非它的主战场 |
| 认为“流批一体”就是一套代码到处跑 | 流批一体强调语义与 API 统一，但流模式与批模式在状态、输出和优化上仍有差异，第 05 章会对比 |
| 只看延迟，忽略结果正确性 | 低延迟但重复计算或丢数据在金融、账务场景不可接受；Exactly-Once 与事件时间是必学内容 |
| 照搬 1.x 教程代码导致编译失败 | Flink 2.x 已移除 DataSet API、`TableSource` 等，旧 `SourceFunction`、`SinkFunction` 已废弃并移入 legacy 包，需按 2.x API 编写 |
| 以为 Flink 只能做实时 | Flink SQL 的批模式同样可以处理有界数据，2.x 还支持自适应批执行 |
| 直接使用处理时间做所有计算 | 处理时间实现简单但结果受到达顺序和网络抖动影响；需要可复现、正确的结果时应使用事件时间 |
| 并行度设置越大越好 | 并行度受 Slot、资源、数据源分区数限制，过高会增加调度与网络开销，第 02、12 章详细讨论 |

## 六、本章小结

- 批处理面向有界数据、定时产出结果；流处理面向无界数据、持续产出结果；流批一体用同一套 API 与引擎统一两者。
- Flink 的核心能力包括低延迟、Exactly-Once、事件时间、有状态计算、高可用与流批一体，分别对应后续章节的时间、窗口、状态、Checkpoint 等内容。
- 典型场景包括实时数仓、实时风控、监控告警、CDC 入湖与实时大屏。
- 本课程基线为 Flink 2.3.1 + Java 17：移除了 DataSet API、`TableSource` / `TableSink`、per-job 模式，旧 `SourceFunction` / `SinkFunction` 已废弃并移入 legacy 包，新增 ForSt、Materialized Table、`FROM_CHANGELOG` / `TO_CHANGELOG` 与自适应批执行。
- 学习路线分为入门筑基、核心能力、生产实战、专家进阶四个阶段，下一章开始进入 Flink 的架构与核心概念。

## 七、自测题

1. **选择题**：下列关于流批一体的说法，哪一项最准确？
   A. 批处理比流处理更快，所以用批处理代替流处理
   B. 用同一套 API、同一套语义、同一个引擎同时处理有界数据和无界数据
   C. 流处理只能处理无界数据，不能处理有界数据
   D. 流批一体要求所有作业都必须常驻运行
2. **选择题**：下列哪一项在 Flink 2.x 中已被移除？
   A. DataStream API　B. Table API　C. DataSet API　D. SQL Client
3. **简答题**：列出 Flink 的三项核心能力，并分别说明它解决了流处理中的什么问题。
4. **简答题**：事件时间与处理时间有什么区别？为什么实时统计通常推荐使用事件时间？
5. **操作题（认知类）**：某电商希望“实时大屏每 10 秒刷新一次各品类成交额”，同时“每天凌晨生成一份全量对账报表”。请分别说明这两个需求适合的执行模式，以及可以复用哪些 Flink 能力。
6. **简答题**：说出 Flink 2.x 相比 1.x 的三项重要变化，并说明为什么阅读旧教程时需要注意版本差异。

<details>
<summary>参考答案</summary>

1. **B**。流批一体强调 API、语义与引擎统一；批处理处理有界数据、流处理处理无界数据，两者并非互相替代。
2. **C**。Flink 2.0 移除了 DataSet API，批处理统一使用 DataStream API 的批执行模式或 SQL 的批模式。
3. 参考要点：低延迟与高吞吐（数据到达即可快速计算）；Exactly-Once（Checkpoint 与两阶段提交保证故障恢复后不丢不重）；事件时间与 Watermark（解决乱序与延迟数据下结果正确的问题）；有状态计算（支撑聚合、去重、Join）；高可用（JobManager 高可用与 Savepoint 支持故障恢复和升级）。答出任意三项并说明对应问题即可。
4. 处理时间是算子所在机器的系统时间，实现简单但结果受数据到达顺序与网络延迟影响；事件时间是数据产生时自带的时间戳，配合 Watermark 处理乱序与迟到数据，结果可复现、更符合业务语义，因此实时统计通常推荐事件时间。
5. 实时大屏适合 `streaming` 模式，使用事件时间窗口聚合（按 10 秒滚动窗口、按品类分组）持续输出更新结果；凌晨对账报表适合 `batch` 模式，对前一天有界数据做一次性聚合。两者都可以用 Flink SQL 编写，复用窗口、聚合、连接器等能力。
6. 参考要点：移除 DataSet API、Sink V1、`TableSource` / `TableSink` 等旧 API，`SourceFunction` / `SinkFunction` 废弃并移入 legacy 包；移除 per-job 部署模式；配置文件升级为 `config.yaml`；Java 17 成为默认运行时；新增 ForSt、Materialized Table、`FROM_CHANGELOG` / `TO_CHANGELOG`、自适应批执行等。旧教程中的类名、配置项和写法在 2.x 中可能已不存在，需以 2.3 官方文档与本课程代码为准。

</details>

## 八、官方参考

- Flink 2.3 文档 · 概念概览：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/concepts/overview/>
- Flink 2.3 文档 · 有状态流处理：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/concepts/stateful-stream-processing/>
- Flink 2.3 文档 · 时间与窗口概念：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/concepts/time/>
- Flink 2.3 文档 · Table API 与 SQL：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/table/>
- Flink 2.0 发布说明：<https://flink.apache.org/2025/03/24/apache-flink-2.0.0-a-new-era-of-real-time-data-processing/>
- Flink 2.3.0 发布说明：<https://flink.apache.org/2026/06/25/apache-flink-2.3.0-release-announcement/>
