# 第 19 章 认证与自测

> 所属阶段：阶段四 · 专家进阶 ｜ 难度：⭐⭐⭐⭐ ｜ 前置章节：第 01~18 章（全部章节）

## 学习目标

学完本章，你将能够：

- 对照 Flink 专家能力模型，定位自己在概念、开发、机制、工程与专家能力上的薄弱环节
- 理解笔试与实验考核的考核方式、题型分布与评分规则
- 独立完成一套 100 分模拟试卷，并达到 80 分及以上的通过线
- 按实验考核清单完成 8 个动手任务，具备可验证的工程实践能力
- 制定后续进阶路线，持续通过官方文档、FLIP、源码与社区提升

## 本章导读

认证不是“背题”，而是用统一标准检验你是否真的掌握了从开发到生产的完整能力。考核分为两部分：**笔试（100 分，≥ 80 分通过）** 与 **实验考核（全部任务通过）**，两者都通过才算完成认证。

```mermaid
flowchart LR
    A["学习第 01~18 章"] --> B["对照能力模型<br/>定位薄弱环节"]
    B --> C["模拟笔试<br/>mock-exam.md（100 分）"]
    C --> D{"笔试 ≥ 80 分？"}
    D -->|"否"| E["查看 answers.md<br/>回补对应章节"]
    E --> C
    D -->|"是"| F["完成实验考核<br/>8 个动手任务"]
    F --> G{"全部通过？"}
    G -->|"否"| H["重做未通过任务"]
    H --> F
    G -->|"是"| I["认证通过"]
```

## 一、能力模型

```mermaid
mindmap
  root((Flink 专家能力))
    概念与架构
      流批一体
      作业图与调度
      并行度与资源
    开发能力
      Flink SQL
      DataStream API
      Table API
      CEP
    核心机制
      时间与 Watermark
      状态管理
      Checkpoint 与 Exactly-Once
    工程能力
      连接器与数据集成
      性能调优
      监控告警
      部署与运维
      安全
    专家能力
      故障排查
      内核源码
      架构设计
      实时数仓实战
```

| 能力域 | 对应章节 | 主要考核形式 |
| --- | --- | --- |
| 概念与架构 | 第 01~03 章 | 单选、多选、判断 |
| 开发能力（DataStream / SQL / Table API / CEP） | 第 04~05、09、11 章 | 单选、简答、实验 |
| 核心机制（时间、状态、容错） | 第 06~08 章 | 单选、多选、判断、简答、场景 |
| 工程能力（连接器、调优、监控、部署、安全） | 第 10、12~15 章 | 单选、多选、场景、实验 |
| 专家能力（排障、内核、架构、实战） | 第 16~18 章 | 场景设计、实验、综合项目 |

## 二、考核方式与评分规则

### 1. 通过条件

| 考核项 | 形式 | 通过标准 |
| --- | --- | --- |
| 笔试 | 闭卷，满分 100 分 | 得分 ≥ 80 分 |
| 实验考核 | 上机动手，8 个任务 | 全部任务通过（每项“通过 / 不通过”） |
| 认证结果 | 笔试与实验考核均通过 | 通过；任一项未通过需补考未通过项 |

### 2. 笔试题型与分值

| 题型 | 题量 | 每题分值 | 小计 | 考查重点 |
| --- | --- | --- | --- | --- |
| 单项选择题 | 15 题 | 2 分 | 30 分 | 核心概念、机制辨析、版本差异 |
| 多项选择题 | 5 题 | 3 分 | 15 分 | 跨章节综合理解 |
| 判断题 | 5 题 | 2 分 | 10 分 | 常见误区与边界条件 |
| 简答题 | 3 题 | 5 分 | 15 分 | 原理表述与流程完整性 |
| 场景设计题 | 2 题 | 10 分 | 20 分 | 架构设计、容量与方案权衡 |
| 实验题 | 1 题 | 10 分 | 10 分 | 命令、配置与验证步骤 |
| **合计** | **31 题** | — | **100 分** | 覆盖第 01~18 章 |

多项选择题评分规则：**全部选对得 3 分；漏选且无错选得 1 分；错选或多选得 0 分**。简答题、场景设计题、实验题按评分要点分步给分，答出要点即可得分，不要求逐字一致。

### 3. 实验考核规则

- 每项任务由考核人（或自查清单）按“验收标准”判定通过 / 不通过，不设部分分。
- 允许查阅官方文档，但需独立完成命令、代码与配置。
- 未通过的任务可在补考时重做；需保留命令记录、运行结果（Web UI 截图、日志片段或指标查询结果）作为凭证。

## 三、模拟考试说明

- 模拟试卷：[模拟试卷（mock-exam.md）](mock-exam.md)
- 答案与解析：[答案与解析（answers.md）](answers.md)

| 题型 | 题号 | 分值 | 建议用时 |
| --- | --- | --- | --- |
| 单项选择题 | 第 1~15 题 | 30 分 | 20 分钟 |
| 多项选择题 | 第 16~20 题 | 15 分 | 10 分钟 |
| 判断题 | 第 21~25 题 | 10 分 | 5 分钟 |
| 简答题 | 第 26~28 题 | 15 分 | 25 分钟 |
| 场景设计题 | 第 29~30 题 | 20 分 | 35 分钟 |
| 实验题 | 第 31 题 | 10 分 | 25 分钟 |
| **合计** | **31 题** | **100 分** | **120 分钟** |

考试建议：

1. **闭卷完成客观题与简答题**：不查文档，检验真实掌握程度；场景题可写要点与图示。
2. **实验题可上机**：提前执行 `cd docker && docker compose up -d --build` 并确认 Web UI 可访问。
3. **先易后难**：客观题控制在 35 分钟内完成，为简答、场景与实验留足时间。
4. **自评与复盘**：完成后对照 [answers.md](answers.md) 逐题打分；低于 80 分的章节回到对应章节重读并重做实验，至少间隔一天再重考一次。

## 四、实验考核清单

以下 8 个任务覆盖开发、机制、运维、监控、排障与综合实战，全部在本地 Docker 环境完成。

| 序号 | 任务 | 操作要点 | 验收标准 | 对应章节 |
| --- | --- | --- | --- | --- |
| 1 | 本地集群启动与作业提交 | `cd docker && docker compose up -d --build`；打开 <http://localhost:8081> 确认 1 个 TaskManager、4 个 Slot；运行 `sql-labs/03-quickstart/01-hello-datagen.sql` 并查看 TaskManager 日志 | 能说出 JobManager / TaskManager / Slot / 并行度的关系；能看到 `+I[...]` 输出 | 第 02、03 章 |
| 2 | Flink SQL 窗口作业 | 运行 `sql-labs/06-time-watermark/01-watermark-and-tumble-window.sql` 与 `02-window-tvf-types.sql`；修改窗口大小或 Watermark 延迟后重跑 | 能解释 Watermark 如何触发窗口；能说明 TUMBLE / HOP / CUMULATE / SESSION 的区别 | 第 05、06 章 |
| 3 | Java Keyed State 与 TTL | 本地运行 `com.flinkdocs.ch07.KeyedStateJob`、`StateTtlJob`、`BroadcastStateJob`；执行 `mvn -q test -Dtest=KeyedStateJobTest` | 能说明 ValueState / ListState / Broadcast State 的用法；能把“最近 3 次行为”改为“最近 5 次”并说明清理策略 | 第 07 章 |
| 4 | Kafka Exactly-Once 管道 | 创建 `orders-input`、`orders-output` 主题；运行 `sql-labs/10-connectors/02-kafka-pipeline.sql` 或 `com.flinkdocs.ch10.KafkaPipelineJob`；生产消息并消费输出 | 输出中只出现 `PAID` 订单且带 `level` 字段（SQL）或大写转换结果（Java）；能说明 Checkpoint 与 `transaction.timeout.ms=900000` 的作用 | 第 08、10 章 |
| 5 | Savepoint 触发与恢复 | 运行 `sql-labs/08-checkpoint/02-kafka-savepoint-job.sql` 或 `com.flinkdocs.ch08.CheckpointDemoJob`；执行 `flink stop --savepointPath file:///opt/flink/savepoints <job-id>`；从 Savepoint 恢复（Java 用 `flink run -s`，SQL 用 `SET 'execution.savepoint.path'`） | 能完整演示“提交 → Savepoint → 停止 → 恢复”；恢复后聚合结果从原状态继续，不从头计算 | 第 08 章 |
| 6 | Prometheus + Grafana 监控 | `docker compose --profile monitoring up -d`；在 Prometheus 查询 Checkpoint 耗时、算子吞吐、Task 繁忙度；打开 Grafana（`admin` / `admin`）的 **Flink Labs Overview** 面板 | 能说出至少 5 个核心指标含义；能写出 3 条告警规则（含指标、阈值、持续时间） | 第 13 章 |
| 7 | 故障排查 | 给定一个异常作业（反压、Checkpoint 超时或状态恢复失败），通过 Web UI、日志与 Prometheus 指标定位根因并修复 | 30 分钟内给出“现象 → 证据 → 根因 → 修复 → 验证”的书面记录 | 第 12、16 章 |
| 8 | 综合项目：电商实时订单分析平台 | 创建 `ods_orders` 主题并运行 `sql-labs/18-production-practice/01-ecommerce-realtime.sql`；生产测试消息验证窗口结果；补充监控面板、Savepoint 运维步骤与数据质量校验 | 提交架构图（ODS→DWD→DWS→ADS）、可运行脚本、监控说明与运维手册，满足第 18 章验收标准 | 第 18 章 |

**提交物建议**：架构图（可用 Mermaid）、关键命令与输出日志、监控指标截图或 PromQL、Savepoint 恢复记录、故障排查报告、综合项目说明文档。

## 五、备考建议与高频易错点

| 高频易错点 | 正确理解 | 章节 |
| --- | --- | --- |
| 以为窗口到时间就触发 | 事件时间窗口由 Watermark 越过 `window_end` 触发，数据时间不推进则窗口不输出 | 第 06 章 |
| 混淆 Watermark 与 Allowed Lateness | Watermark 控制窗口首次触发时机；Allowed Lateness 允许触发后继续接收迟到数据并再次触发 | 第 06 章 |
| 混淆 Checkpoint 与 Savepoint | Checkpoint 自动周期性触发、用于故障恢复；Savepoint 用户主动触发、格式稳定、用于升级扩缩容 | 第 08 章 |
| 以为开启 Checkpoint 就自动端到端 Exactly-Once | 还需要可重放 Source 与支持事务 / 幂等的 Sink；Kafka Sink 需两阶段提交且事务超时对齐 Broker | 第 08、10 章 |
| 混淆三种状态后端 | HashMap 在堆内存、全量 Checkpoint；RocksDB 在本地磁盘、支持增量；ForSt 是 2.x 存算分离后端 | 第 07 章 |
| 忽视 Regular Join 的状态增长 | Regular Join 保留两侧历史状态，需评估 TTL；Temporal Join / Lookup Join 语义与状态模型不同 | 第 09 章 |
| 以为并行度可以随意大于分区数 | Kafka Source 并行度受分区数限制，多余 Subtask 空闲；作业所需 Slot 数等于最大并行度（默认 Slot Sharing） | 第 02、10 章 |
| 混淆 CEP 的 `followedBy` 与 `next` | `followedBy` 允许中间出现不匹配事件；`next` 要求严格连续 | 第 11 章 |
| 沿用 Flink 1.x 旧 API | 2.x 已移除 DataSet API、Scala DataStream API、Sink V1、`TableSource` / `TableSink` 与 Per-Job 模式；`SourceFunction` / `SinkFunction` 已废弃并移入 legacy 包 | 第 01、04、14 章 |
| 找不到 `print` 输出 | `print` 写到 TaskManager 标准输出，应查看 `docker compose logs -f taskmanager` | 第 03 章 |
| 反压定位方向错误 | `backPressuredTime` 高说明被下游拖慢；瓶颈是下游 `busyTime` 高且反压低的算子 | 第 12、16 章 |

## 六、学习资源与进阶路线

### 1. 学习资源

| 资源 | 地址 | 用途 |
| --- | --- | --- |
| Flink 2.3 官方文档 | <https://nightlies.apache.org/flink/flink-docs-release-2.3/> | 概念、API、配置、运维的权威依据 |
| Flink 2.3 中文文档 | <https://nightlies.apache.org/flink/flink-docs-release-2.3/zh/> | 中文对照阅读 |
| Flink Improvement Proposals（FLIP） | <https://cwiki.apache.org/confluence/display/FLINK/Flink+Improvement+Proposals> | 理解新特性设计动机与演进方向 |
| Apache Flink GitHub 源码 | <https://github.com/apache/flink> | 阅读内核、调试问题、提交 Issue / PR |
| Flink 官方博客与 Release Notes | <https://flink.apache.org/blog/> | 版本特性与生产实践案例 |
| Flink 社区 | <https://flink.apache.org/community/> | 邮件列表、用户与开发者交流 |
| Flink Kubernetes Operator 文档 | <https://nightlies.apache.org/flink/flink-kubernetes-operator-docs-main/> | Kubernetes 上部署与运维 Flink |
| Flink CDC 文档 | <https://nightlies.apache.org/flink/flink-cdc-docs-stable/> | CDC 入湖与数据同步 |
| Apache Kafka 文档 | <https://kafka.apache.org/documentation/> | Kafka 事务、分区与消费语义 |
| Paimon / Iceberg 文档 | <https://paimon.apache.org/docs/master/>、<https://iceberg.apache.org/docs/latest/> | 湖仓存储与实时数仓 |

### 2. 进阶路线

```mermaid
flowchart LR
    L1["初级 · 能开发<br/>SQL / DataStream 作业"] --> L2["中级 · 能保障<br/>状态 / Checkpoint / 调优 / 监控"]
    L2 --> L3["高级 · 能架构<br/>实时数仓 / K8s 部署 / 安全 / 排障"]
    L3 --> L4["专家 · 能引领<br/>容量规划 / 内核源码 / 规范与平台"]
```

| 阶段 | 能力目标 | 推荐产出 |
| --- | --- | --- |
| 初级 | 独立编写并提交 SQL 与 DataStream 作业，理解并行度、Slot、窗口与状态 | WordCount、实时订单统计、Kafka 管道 |
| 中级 | 掌握 Watermark、Keyed State、Checkpoint / Savepoint、Exactly-Once 与调优 | 端到端 Exactly-Once 管道、Savepoint 扩缩容演练、调优报告 |
| 高级 | 能设计并运维生产级实时数仓，部署到 Kubernetes / GKE，处理安全与故障 | 实时数仓方案、监控告警体系、部署流水线、排障手册 |
| 专家 | 能主导容量规划与架构演进，理解内核源码，沉淀规范与平台能力 | 容量评估报告、源码笔记、架构评审与技术规范 |

## 七、本章小结

- 认证由 **笔试 100 分（≥ 80 分通过）** 与 **实验考核（8 个任务全部通过）** 组成，两者均通过才算完成。
- 模拟试卷共 31 题、100 分，覆盖第 01~18 章；多选漏选无错选得 1 分，错选或多选得 0 分。
- 实验考核覆盖本地集群、SQL 窗口、Java 状态、Kafka Exactly-Once、Savepoint 恢复、监控、排障与综合项目。
- 复盘错题时回到对应章节重读并重做实验，比反复刷题更有效。
- 进阶路径：能开发 → 能保障 → 能架构 → 能引领，持续借助官方文档、FLIP、源码与社区成长。

## 八、官方参考

- Flink 2.3 官方文档：<https://nightlies.apache.org/flink/flink-docs-release-2.3/>
- Flink 2.3 中文文档：<https://nightlies.apache.org/flink/flink-docs-release-2.3/zh/>
- Flink 官方社区：<https://flink.apache.org/community/>
- Flink Improvement Proposals：<https://cwiki.apache.org/confluence/display/FLINK/Flink+Improvement+Proposals>
- Apache Flink GitHub：<https://github.com/apache/flink>
- Flink 博客：<https://flink.apache.org/blog/>
