# Apache Flink 从 0 基础到专家 · 学习路径

> 本文件给出完整的四阶段学习路线、每章目标、动手实验与验收标准。建议按顺序推进；有经验的读者可根据“前置知识”直接跳到薄弱环节。

## 一、能力模型（专家画像）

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

## 二、四阶段路线图

```mermaid
flowchart LR
    subgraph S1["阶段一 · 入门筑基（第 1~2 周）"]
        direction TB
        C1["01 认识 Flink"] --> C2["02 架构与核心概念"] --> C3["03 环境搭建与快速上手"] --> C4["04 DataStream 基础"] --> C5["05 SQL 入门"]
    end
    subgraph S2["阶段二 · 核心能力（第 3~5 周）"]
        direction TB
        C6["06 时间、Watermark 与窗口"] --> C7["07 状态管理"] --> C8["08 Checkpoint 与 Exactly-Once"] --> C9["09 Table API 与 SQL 进阶"] --> C10["10 连接器与数据集成"]
    end
    subgraph S3["阶段三 · 生产实战（第 6~8 周）"]
        direction TB
        C11["11 CEP"] --> C12["12 性能调优"] --> C13["13 监控与可观测性"] --> C14["14 部署与 GKE"] --> C15["15 安全"] --> C16["16 故障排查"]
    end
    subgraph S4["阶段四 · 专家进阶（第 9~12 周）"]
        direction TB
        C17["17 内核与源码"] --> C18["18 生产实战案例"] --> C19["19 认证与综合考核"]
    end
    S1 --> S2 --> S3 --> S4
```

> 周数为参考节奏，按每天 1~2 小时学习估算；全职学习可压缩到 3~4 周。

---

## 三、阶段一 · 入门筑基

**阶段目标**：建立对 Flink 的完整心智模型，能在本地 Docker 集群独立提交并查看 SQL 与 Java 作业。

### 第 01 章 认识 Apache Flink

- **前置知识**：无
- **学习目标**：
  - 理解批处理、流处理与流批一体的区别与适用场景
  - 说出 Flink 的核心能力（低延迟、Exactly-Once、事件时间、状态、高可用）
  - 了解 Flink 2.x 的关键变化与生态（Kafka、CDC、Paimon、Iceberg、Kubernetes Operator）
- **实验**：无代码实验，完成本章自测题
- **验收**：能用 3 句话向同事解释“为什么实时计算需要 Flink”

### 第 02 章 架构与核心概念

- **前置知识**：第 01 章
- **学习目标**：
  - 掌握 Client、JobManager、TaskManager、Slot、Task / Subtask 的关系
  - 理解并行度、算子链（Operator Chain）、数据交换策略（Forward / Hash / Rescale / Broadcast）
  - 了解 Flink 内存模型与线程模型
- **实验**：在 Web UI 中观察一个作业的 JobGraph、并行度、Slot 与算子链
- **验收**：能画出“一个 4 并行度 WordCount 作业”从提交到执行的完整链路图

### 第 03 章 环境搭建与快速上手

- **前置知识**：第 02 章
- **学习目标**：
  - 使用 Docker Compose 启动 Flink + Kafka 本地环境
  - 熟悉 Web UI、SQL Client、`flink run` 提交方式
  - 跑通第一个 SQL 作业与第一个 Java 作业
- **实验**：
  - SQL：`sql-labs/03-quickstart/01-hello-datagen.sql`
  - Java：`com.flinkdocs.ch03.WordCountJob`
- **验收**：能在 Web UI 看到运行中的作业，并在日志或终端看到输出结果

### 第 04 章 DataStream API 基础

- **前置知识**：第 03 章
- **学习目标**：
  - 掌握执行环境、Source、Transformation、Sink 的编程模型
  - 熟练使用 `map` / `flatMap` / `filter` / `keyBy` / `window` / `reduce` / `union` / `connect`
  - 理解 Flink 类型系统、序列化与 `TypeInformation`
  - 掌握 Side Output 与 ProcessFunction 基础
- **实验**：
  - SQL：`sql-labs/04-datastream-basics/`
  - Java：`com.flinkdocs.ch04.*`
- **验收**：不参考资料写出“按用户统计 PV/UV（简化版）”的 DataStream 作业

### 第 05 章 Flink SQL 入门

- **前置知识**：第 03 章，会基础 SQL
- **学习目标**：
  - 掌握 SQL Client 的使用与常用配置
  - 会写 DDL（连接器、计算列、Watermark、主键）与 DML（INSERT、VALUES、SELECT）
  - 理解动态表、连续查询、流表二元性、Changelog 与结果模式
  - 掌握常用内置函数与时间属性
- **实验**：
  - SQL：`sql-labs/05-sql-basics/`（多份脚本）
  - Java：`com.flinkdocs.ch05.TableApiBasicJob`
- **验收**：独立完成“实时订单统计（按分钟、按品类）”SQL 作业

---

## 四、阶段二 · 核心能力

**阶段目标**：掌握 Flink 最核心的四大机制——时间、窗口、状态、容错，并具备连接外部系统的能力。

### 第 06 章 时间语义、Watermark 与窗口

- **前置知识**：第 04、05 章
- **学习目标**：
  - 区分事件时间、处理时间、摄入时间，理解乱序与迟到数据
  - 掌握 Watermark 的生成、传播、空闲分区与对齐机制
  - 掌握滚动、滑动、会话、累积窗口及窗口 TVF
  - 掌握 Trigger、Evictor、AllowedLateness 与定时器（Timer）
- **实验**：
  - SQL：`sql-labs/06-time-watermark/`（Watermark、窗口 TVF、迟到数据）
  - Java：`com.flinkdocs.ch06.*`（事件时间窗口、ProcessFunction 定时器）
- **验收**：能解释“Watermark 为何不推进导致窗口不触发”，并独立写出 1 个事件时间窗口作业

### 第 07 章 状态管理

- **前置知识**：第 04、06 章
- **学习目标**：
  - 区分 Keyed State 与 Operator State，掌握 Value / List / Map / Reducing / Aggregating State
  - 掌握 Broadcast State 与 State TTL
  - 理解 HashMap、EmbeddedRocksDB、ForSt 三种 StateBackend 的适用场景
  - 了解状态序列化、Schema Evolution 与 State Processor API
- **实验**：
  - SQL：`sql-labs/07-state/`（聚合状态、去重、TTL）
  - Java：`com.flinkdocs.ch07.*`（Keyed State、TTL、Broadcast State）
- **验收**：能用 Keyed State 实现“用户最近 N 次行为”并说明状态清理策略

### 第 08 章 Checkpoint、Savepoint 与 Exactly-Once

- **前置知识**：第 07 章
- **学习目标**：
  - 理解一致性模型（At-Most-Once / At-Least-Once / Exactly-Once）
  - 掌握 Checkpoint 流程：Barrier 注入、对齐、异步快照、完成通知
  - 掌握 Unaligned Checkpoint、增量 Checkpoint、重启策略
  - 掌握 Savepoint 的触发、恢复与扩缩容；理解端到端两阶段提交
- **实验**：
  - SQL：`sql-labs/08-checkpoint/`（开启 Checkpoint、查询状态、Savepoint）
  - Java：`com.flinkdocs.ch08.*`（Checkpoint 配置、重启策略、故障恢复演示）
- **验收**：能手工完成“提交作业 → 触发 Savepoint → 停止 → 从 Savepoint 恢复并改变并行度”

### 第 09 章 Table API 与 SQL 进阶

- **前置知识**：第 05、06、07 章
- **学习目标**：
  - 掌握 Table API 与 SQL 互转、DataStream 与 Table 互转
  - 掌握 Regular Join、Interval Join、Temporal Join、Lookup Join 与维表关联
  - 掌握窗口聚合、TopN、去重、Changelog 转换（`FROM_CHANGELOG` / `TO_CHANGELOG`）
  - 了解 Materialized Table（2.x 物化表）与自定义函数（UDF / UDAF / UDTF / UDAF-T）
- **实验**：
  - SQL：`sql-labs/09-table-api/`
  - Java：`com.flinkdocs.ch09.*`
- **验收**：完成“订单流 + 用户维表 + 商品维表”的实时宽表构建并解释更新流处理方式

### 第 10 章 连接器与数据集成

- **前置知识**：第 04、05、08 章
- **学习目标**：
  - 熟练配置 Kafka Source / Sink（含 Exactly-Once、分区与偏移量）
  - 掌握 Filesystem、DataGen、Print、Blackhole 连接器与 Format（JSON / CSV / Avro）
  - 了解 Flink CDC 与数据湖（Paimon / Iceberg）集成思路
  - 掌握自定义 Source / Sink V2 接口
- **实验**：
  - SQL：`sql-labs/10-connectors/`（Kafka → Flink → Kafka / Filesystem）
  - Java：`com.flinkdocs.ch10.*`（KafkaSource / KafkaSink、FileSink）
- **验收**：搭建“Kafka 生产 → Flink SQL 清洗 → Kafka 输出”的端到端管道

---

## 五、阶段三 · 生产实战

**阶段目标**：具备把 Flink 作业稳定运行在生产环境的能力：调优、监控、部署、安全与排障。

### 第 11 章 复杂事件处理 CEP

- **前置知识**：第 04、06 章
- **学习目标**：掌握 Pattern API、量词、匹配策略、超时处理；掌握 SQL `MATCH_RECOGNIZE`
- **实验**：
  - SQL：`sql-labs/11-cep/`
  - Java：`com.flinkdocs.ch11.CepFraudJob`
- **验收**：实现“连续 3 次大额交易触发风控告警”

### 第 12 章 性能调优

- **前置知识**：第 02、06、07、08 章
- **学习目标**：掌握反压定位方法、并行度与资源规划、数据倾斜治理、MiniBatch / 两阶段聚合、内存与 GC、Checkpoint 调优、执行计划分析
- **实验**：
  - SQL：`sql-labs/12-performance/`
  - Java：`com.flinkdocs.ch12.*`
- **验收**：针对一个慢作业给出“瓶颈定位 → 调优方案 → 验证指标”的完整报告

### 第 13 章 监控与可观测性

- **前置知识**：第 03、08 章
- **学习目标**：熟悉 Web UI 关键指标、Metrics 体系、Prometheus 采集与 Grafana 面板、日志配置与告警规则
- **实验**：启动 `docker compose --profile monitoring up -d`，在 Grafana 查看 Checkpoint、吞吐、反压指标
- **验收**：搭建包含 5 个核心指标的面板，并写出 3 条告警规则

### 第 14 章 部署与运维

- **前置知识**：第 08、13 章
- **学习目标**：掌握 Session / Application 模式、Standalone、Kubernetes Operator、GKE 部署、高可用、扩缩容、升级与 Savepoint 停机、CI/CD
- **实验**：
  - 本地：`docker compose` 部署
  - GKE（可选）：`14-deployment/gke/` 下的 manifests 与 Helm values
- **验收**：能设计“从本地镜像构建到 GKE 滚动升级”的部署流水线

### 第 15 章 安全

- **前置知识**：第 10、14 章
- **学习目标**：掌握认证授权、REST / Web UI 安全、SSL/TLS、Kafka SASL、Kerberos、SQL 安全与密钥管理（GCP Secret Manager）
- **实验**：配置 SSL 或 SASL 的最小示例，检查 Web UI 鉴权配置
- **验收**：能列出生产集群的安全检查清单（Checklist）

### 第 16 章 故障排查手册

- **前置知识**：第 08、12、13、14 章
- **学习目标**：掌握 OOM、Checkpoint 失败、反压、数据延迟、状态恢复失败、序列化异常、Kafka 消费滞后等问题的排查路径
- **实验**：按照手册复现 3 个典型故障并定位
- **验收**：能在 30 分钟内定位一个陌生 Flink 作业的常见故障

---

## 六、阶段四 · 专家进阶

**阶段目标**：理解 Flink 内核原理，能主导架构设计并通过综合认证考核。

### 第 17 章 内核与源码

- **前置知识**：第 02、06、07、08 章
- **学习目标**：
  - 理解作业提交、JobGraph → ExecutionGraph → 调度与容错流程
  - 理解 Task 生命周期、内存管理、网络栈与信用制流控
  - 理解 Checkpoint 源码流程与 Table / SQL 编译优化流程
- **实验**：源码阅读笔记模板 + 关键类定位练习
- **验收**：能画出 Checkpoint 关键调用链与 SQL 从解析到执行计划的主要阶段

### 第 18 章 生产实战案例

- **前置知识**：第 06~14 章
- **学习目标**：掌握实时数仓分层（ODS / DWD / DWS / ADS）、实时大屏、实时风控、CDC 入湖、容量评估与数据质量保障
- **实验**：完成综合项目——“电商实时订单分析平台”
- **验收**：提交架构图、SQL / Java 实现、监控面板与运维手册

### 第 19 章 认证与自测

- **前置知识**：全部章节
- **学习目标**：通过模拟考试检验知识与实践能力
- **实验**：完成 `19-certification/mock-exam.md` 与实验考核
- **验收**：笔试 ≥ 80 分，且实验考核全部通过

---

## 七、学习检查清单

- [ ] 我能在本地启动 Flink 集群并打开 Web UI
- [ ] 我能独立编写并提交 Flink SQL 与 Java 作业
- [ ] 我能解释 Watermark、窗口、状态、Checkpoint 的协作关系
- [ ] 我能配置 Kafka 端到端 Exactly-Once 管道
- [ ] 我能定位反压与 Checkpoint 失败的根因
- [ ] 我能搭建 Prometheus + Grafana 监控
- [ ] 我能把作业部署到 Kubernetes / GKE 并完成升级
- [ ] 我能画出作业调度与 Checkpoint 的关键流程
- [ ] 我完成了综合实战项目并通过模拟考试

## 八、推荐学习资料

- Apache Flink 官方文档（2.3）：<https://nightlies.apache.org/flink/flink-docs-release-2.3/>
- Flink 官方博客与 Release Notes：<https://flink.apache.org/blog/>
- Flink Improvement Proposals（FLIP）：<https://cwiki.apache.org/confluence/display/FLINK/Flink+Improvement+Proposals>
- Apache Kafka 官方文档：<https://kafka.apache.org/documentation/>
- Apache Flink GitHub 源码：<https://github.com/apache/flink>
- Flink Kubernetes Operator：<https://nightlies.apache.org/flink/flink-kubernetes-operator-docs-main/>
