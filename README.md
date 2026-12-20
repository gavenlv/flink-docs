# Apache Flink 从 0 基础到专家

> 一套面向 **零基础学习者** 的 Apache Flink 实战型课程仓库：**Markdown 图文手册 + 本地 Docker 实验环境 + SQL / Java 双路线可运行实验代码 + 自测与认证题库**。
>
> 学完本课程，你将能够独立完成 Flink 实时作业的开发、调优、部署与故障排查，并具备阅读内核源码与设计生产级实时数仓的能力。

- **版本基线**：Apache Flink **2.3.1**（Scala 2.12 / Java 17）
- **实验环境**：Docker Compose（Flink Session Cluster + Kafka KRaft + 可选 Prometheus/Grafana）
- **代码路线**：Flink SQL 与 Java DataStream / Table API **并重**，每条知识点尽量提供两种实现
- **内容语言**：简体中文
- **进阶方向**：本地 Docker 实操 → Kubernetes / GKE 生产部署与运维

---

## 一、这套课程适合谁

| 人群 | 起点 | 学完能做什么 |
| --- | --- | --- |
| 大数据 / 后端初学者 | 会基本 SQL，了解 Java 语法即可 | 独立写出可运行的 Flink SQL / DataStream 作业 |
| 传统数仓 / ETL 工程师 | 熟悉 Hive / Spark 批处理 | 掌握流批一体、事件时间、状态与 Exactly-Once |
| 实时计算开发工程师 | 用过 Flink 1.x 或写过简单作业 | 补齐 2.x 新特性、调优、运维、内核原理 |
| 架构师 / 技术负责人 | 有分布式系统经验 | 能做容量规划、高可用部署、生产故障定位 |

> **零基础说明**：第 01~05 章会从“什么是流计算”讲起，不要求你事先了解 Flink、Kafka 或分布式计算；只需要会基础的 SQL 和 Java 语法。

---

## 二、学习路线总览

```mermaid
flowchart TD
    A["阶段一 · 入门筑基<br/>01 认识 Flink → 02 架构 → 03 快速上手 → 04 DataStream 基础 → 05 SQL 入门"] --> B["阶段二 · 核心能力<br/>06 时间与窗口 → 07 状态 → 08 Checkpoint → 09 Table API 进阶 → 10 连接器"]
    B --> C["阶段三 · 生产实战<br/>11 CEP → 12 性能调优 → 13 监控 → 14 部署与 GKE → 15 安全 → 16 故障排查"]
    C --> D["阶段四 · 专家进阶<br/>17 内核与源码 → 18 生产实战案例 → 19 认证与综合考核"]
```

| 阶段 | 章节 | 核心目标 | 阶段验收 |
| --- | --- | --- | --- |
| 阶段一 · 入门筑基 | 01 ~ 05 | 理解 Flink 架构，能独立提交 SQL 与 Java 作业 | 完成 WordCount、实时词频统计与第一条 Kafka 管道 |
| 阶段二 · 核心能力 | 06 ~ 10 | 掌握事件时间、Watermark、窗口、状态、Checkpoint、Table API 与连接器 | 完成实时订单统计、维表关联、端到端 Exactly-Once 管道 |
| 阶段三 · 生产实战 | 11 ~ 16 | 掌握 CEP、调优、监控告警、K8s/GKE 部署、安全与排障 | 在本地完成监控面板搭建，并在 GKE 部署一套高可用集群 |
| 阶段四 · 专家进阶 | 17 ~ 19 | 理解内核原理，能设计生产级实时数仓并通过综合考核 | 完成源码导读笔记、架构方案设计与认证模拟考试（≥ 80 分） |

完整学习路径、每章产出与验收标准见 [LEARNING-PATH.md](LEARNING-PATH.md)。

---

## 三、仓库结构

```text
flink-docs/
├── README.md                    # 本文件：项目总览与快速开始
├── LEARNING-PATH.md             # 完整学习路径与阶段验收标准
├── docker/                      # 本地实验环境（Docker Compose + 自定义镜像 + 监控配置）
├── sql-labs/                    # 各章节 Flink SQL 实验脚本
├── java-labs/                   # 各章节 Java DataStream / Table API 实验工程（Maven）
├── assets/animations/           # 课程循环动图（Watermark、Checkpoint、Exactly-Once、反压等）
├── tools/animations/            # 可运行的动图生成脚本（Python + Pillow）
├── 01-overview/                 # 第 01 章 认识 Apache Flink
├── 02-architecture/             # 第 02 章 架构与核心概念
├── 03-quickstart/               # 第 03 章 环境搭建与快速上手
├── 04-datastream-basics/        # 第 04 章 DataStream API 基础
├── 05-sql-basics/               # 第 05 章 Flink SQL 入门
├── 06-time-watermark/           # 第 06 章 时间语义、Watermark 与窗口
├── 07-state/                    # 第 07 章 状态管理
├── 08-checkpoint/               # 第 08 章 Checkpoint、Savepoint 与 Exactly-Once
├── 09-table-api/                # 第 09 章 Table API 与 SQL 进阶
├── 10-connectors/               # 第 10 章 连接器与数据集成
├── 11-cep/                      # 第 11 章 复杂事件处理 CEP
├── 12-performance/              # 第 12 章 性能调优
├── 13-observability/            # 第 13 章 监控与可观测性
├── 14-deployment/               # 第 14 章 部署与运维（含 Kubernetes / GKE）
├── 15-security/                 # 第 15 章 安全
├── 16-troubleshooting/          # 第 16 章 故障排查手册
├── 17-internals/                # 第 17 章 内核与源码
├── 18-production-practice/      # 第 18 章 生产实战案例
├── 19-certification/            # 第 19 章 认证与自测题库
└── appendix/                    # 附录：术语表、速查表、官方资源
```

每一章通常包含：

- `README.md`：学习目标、核心概念（含 Mermaid 图示与 GIF 动图）、原理讲解、实验步骤、常见坑、自测题、官方参考链接
- `../sql-labs/0X-*/`：对应的 Flink SQL 实验脚本
- `../java-labs/src/main/java/com/flinkdocs/chXX/`：对应的 Java 实验代码
- `../java-labs/src/test/java/com/flinkdocs/chXX/`：可运行的单元测试

### 可视化动图索引

关键抽象概念配有循环播放的 GIF 动图（原文件位于 `assets/animations/`，点击图片可查看原图）。所有动图均由可运行脚本 [tools/animations/generate_animations.py](tools/animations/generate_animations.py) 生成，修改事件数据或配色后可重新运行 `python tools/animations/generate_animations.py` 一键再生成（说明见 [tools/animations/README.md](tools/animations/README.md)）。

| 动图预览 | 章节 | 演示内容 |
| --- | --- | --- |
| <img src="assets/animations/watermark-window.gif" width="300" alt="Watermark 与滚动窗口"> | [第 06 章](06-time-watermark/README.md) | Watermark 推进、乱序事件归窗、窗口触发 |
| <img src="assets/animations/window-types.gif" width="300" alt="四种窗口类型"> | [第 06 章](06-time-watermark/README.md) | 滚动 / 滑动 / 累积 / 会话窗口的切分与触发 |
| <img src="assets/animations/state-keyby.gif" width="300" alt="Keyed State 路由"> | [第 07 章](07-state/README.md) | keyBy 路由与 Keyed State 本地读写 |
| <img src="assets/animations/checkpoint-barrier.gif" width="300" alt="Checkpoint Barrier"> | [第 08 章](08-checkpoint/README.md) | Barrier 注入、对齐、快照与 Ack |
| <img src="assets/animations/exactly-once.gif" width="300" alt="Exactly-Once 两阶段提交"> | [第 08 章](08-checkpoint/README.md)、[第 10 章](10-connectors/README.md) | Kafka 事务缓冲、Checkpoint 完成提交、下游可见 |
| <img src="assets/animations/fault-recovery.gif" width="300" alt="故障恢复"> | [第 08 章](08-checkpoint/README.md)、[第 16 章](16-troubleshooting/README.md) | 失败重启、从 Checkpoint 恢复状态与位点、重放 |
| <img src="assets/animations/cep-pattern.gif" width="300" alt="CEP 模式匹配"> | [第 11 章](11-cep/README.md) | A → B → C 模式匹配与不匹配事件跳过 |
| <img src="assets/animations/backpressure.gif" width="300" alt="反压传播"> | [第 12 章](12-performance/README.md)、[第 16 章](16-troubleshooting/README.md) | 下游变慢、缓冲积压、credit 耗尽与反压传播 |
| <img src="assets/animations/salt-skew.gif" width="300" alt="加盐两阶段聚合"> | [第 12 章](12-performance/README.md) | 数据倾斜问题与加盐两阶段聚合治理 |

---

## 四、快速开始（5 分钟跑起第一个 Flink 作业）

### 1. 环境要求

| 软件 | 版本要求 | 用途 |
| --- | --- | --- |
| Docker Desktop | 24+（含 Docker Compose v2） | 运行 Flink、Kafka、监控组件 |
| 磁盘 | 建议预留 10 GB | 镜像与检查点数据 |
| 内存 | 建议 ≥ 8 GB 分配给 Docker | 默认 TaskManager 2 GB + Kafka 1 GB |
| JDK | 17（仅运行/编译 Java 实验需要） | Java 17 是 Flink 2.x 默认运行时 |
| Maven | 3.9+（可选，仓库自带 Docker 编译方式） | 构建 `java-labs` |

> 没有本地 JDK/Maven 也可以：`java-labs/README.md` 提供了使用 `maven:3.9-eclipse-temurin-17` 容器编译与运行的方式。

### 2. 启动本地集群

```bash
cd docker
docker compose up -d --build
docker compose ps
```

启动后：

- Flink Web UI：<http://localhost:8081>
- Kafka 外部地址：`localhost:9092`（容器内地址：`kafka:29092`）
- 可选监控（Prometheus + Grafana）：

```bash
docker compose --profile monitoring up -d
# Prometheus: http://localhost:9090
# Grafana:    http://localhost:3000（默认账号 admin / admin）
```

### 3. 运行第一个 Flink SQL 作业

```bash
cd docker
docker compose exec -T jobmanager ./bin/sql-client.sh -f /opt/sql-labs/03-quickstart/01-hello-datagen.sql
```

或者进入交互式 SQL Client 自己敲：

```bash
docker compose exec jobmanager ./bin/sql-client.sh
```

### 4. 提交第一个 Java 作业

```bash
cd java-labs
mvn -q clean package -DskipTests
cd ../docker
docker compose exec jobmanager ./bin/flink run -c com.flinkdocs.ch03.WordCountJob /opt/flink/java-labs/target/flink-labs-1.0.0.jar
```

> 也可以直接 `mvn -q compile exec:exec -Dexec.mainClass=com.flinkdocs.ch03.WordCountJob` 在本地 MiniCluster 运行，无需 Docker。

### 5. 停止并清理

```bash
cd docker
docker compose down          # 保留数据卷
docker compose down -v       # 连同数据卷一起清理
```

更详细的环境说明见 [docker/README.md](docker/README.md)。

---

## 五、课程目录

### 阶段一 · 入门筑基

| 章节 | 标题 | 你将学到 |
| --- | --- | --- |
| [01](01-overview/README.md) | 认识 Apache Flink | 流计算的价值、Flink 能力边界、2.x 新特性、生态与学习地图 |
| [02](02-architecture/README.md) | 架构与核心概念 | JobManager / TaskManager / Client、并行度、Slot、算子链、数据交换、内存模型 |
| [03](03-quickstart/README.md) | 环境搭建与快速上手 | Docker 集群、Web UI、SQL Client、第一个 SQL 与 Java 作业 |
| [04](04-datastream-basics/README.md) | DataStream API 基础 | Source / Transformation / Sink、类型系统、常用算子、UDF、Side Output |
| [05](05-sql-basics/README.md) | Flink SQL 入门 | DDL / DML / 查询、动态表与流表二元性、Changelog、内置函数、结果模式 |

### 阶段二 · 核心能力

| 章节 | 标题 | 你将学到 |
| --- | --- | --- |
| [06](06-time-watermark/README.md) | 时间语义、Watermark 与窗口 | 事件时间 / 处理时间、Watermark 生成与传播、窗口 TVF、DataStream 窗口、定时器 |
| [07](07-state/README.md) | 状态管理 | Keyed State、Operator State、Broadcast State、State TTL、StateBackend 与 ForSt |
| [08](08-checkpoint/README.md) | Checkpoint、Savepoint 与 Exactly-Once | Barrier 对齐、Unaligned Checkpoint、重启策略、两阶段提交、扩缩容恢复 |
| [09](09-table-api/README.md) | Table API 与 SQL 进阶 | 动态表、各类 Join、窗口聚合、去重、Changelog 转换、Materialized Table、UDF |
| [10](10-connectors/README.md) | 连接器与数据集成 | Kafka、Filesystem、DataGen、CDC、数据湖、自定义 Source / Sink V2 |

### 阶段三 · 生产实战

| 章节 | 标题 | 你将学到 |
| --- | --- | --- |
| [11](11-cep/README.md) | 复杂事件处理 CEP | Pattern API、匹配策略、超时处理、SQL `MATCH_RECOGNIZE`、风控案例 |
| [12](12-performance/README.md) | 性能调优 | 反压定位、并行度、数据倾斜、MiniBatch、内存与 GC、Checkpoint 调优 |
| [13](13-observability/README.md) | 监控与可观测性 | Web UI、Metrics 体系、Prometheus + Grafana、日志、告警规则 |
| [14](14-deployment/README.md) | 部署与运维 | Session / Application 模式、K8s Operator、GKE 部署、高可用、扩缩容与升级 |
| [15](15-security/README.md) | 安全 | 认证授权、REST / Web UI 安全、SSL/TLS、SASL、Kerberos、密钥管理 |
| [16](16-troubleshooting/README.md) | 故障排查手册 | OOM、Checkpoint 失败、反压、数据延迟、状态恢复失败、常见异常速查 |

### 阶段四 · 专家进阶

| 章节 | 标题 | 你将学到 |
| --- | --- | --- |
| [17](17-internals/README.md) | 内核与源码 | 作业提交与调度、Task 生命周期、网络栈、内存管理、Checkpoint 与 SQL 编译流程 |
| [18](18-production-practice/README.md) | 生产实战案例 | 实时数仓分层、实时大屏、实时风控、CDC 入湖、容量评估与最佳实践 |
| [19](19-certification/README.md) | 认证与自测 | 能力模型、模拟题、实验考核、答案解析与学习资源 |
| [附录](appendix/README.md) | 附录 | 术语表、配置速查、SQL / API 速查、官方参考链接 |

---

## 六、如何高效学习每一章

建议按以下闭环学习（每章约 2~4 小时，可按基础调整）：

1. **读目标**：先看本章“学习目标”，带着问题读。
2. **看概念与图**：理解 Mermaid 图中的数据流与组件关系，再读原理。
3. **跑 SQL 实验**：按 `sql-labs` 中的脚本逐条执行，观察 Web UI 与输出。
4. **跑 Java 实验**：对照 SQL 与 Java 两种实现，理解 API 与执行计划。
5. **做练习**：先自己动手，再看参考答案。
6. **过自测**：完成章末自测题，答错回到对应小节复习。
7. **留笔记**：把实验结果与踩坑记录写入自己的学习笔记。

> **实验原则**：所有实验均可在本地 Docker 完成，不依赖云资源；第 14 章 GKE 部署为进阶可选，需要 GCP 账号。

---

## 七、版本与兼容性说明

- 本仓库以 **Flink 2.3.1** 为基线，Java 代码使用 **Java 17** 编译，对应 Docker 镜像 `flink:2.3.1-scala_2.12-java17`。
- Flink 2.x 相比 1.x 的重要变化（课程中会反复强调）：
  - 移除了 DataSet API、Scala DataStream API、Sink V1、`TableSource` / `TableSink` 等旧 API，`SourceFunction` / `SinkFunction` 已废弃并移入 legacy 包；
  - Java 17 为默认运行时，配置文件升级为 `config.yaml`；
  - 新增 **ForSt** 存算分离状态后端、**Materialized Table** 物化表、`FROM_CHANGELOG` / `TO_CHANGELOG` 等能力；
  - Kafka 连接器使用与 Flink 2.x 对齐的 `5.1.0-2.3` 版本。
- 如果你所在团队仍在使用 Flink 1.20 等旧版本，阅读时请留意各章“版本差异”提示，核心概念与调优思路基本通用。

---

## 八、官方资源

- Apache Flink 官网：<https://flink.apache.org/>
- Flink 2.3 官方文档：<https://nightlies.apache.org/flink/flink-docs-release-2.3/>
- Flink 中文文档（社区）：<https://nightlies.apache.org/flink/flink-docs-release-2.3/zh/>
- Flink 下载页：<https://flink.apache.org/downloads/>
- Flink GitHub：<https://github.com/apache/flink>
- Flink 2.0 发布说明：<https://flink.apache.org/2025/03/24/apache-flink-2.0.0-a-new-era-of-real-time-data-processing/>
- Flink 2.3.0 发布说明：<https://flink.apache.org/2026/06/25/apache-flink-2.3.0-release-announcement/>

---

## 九、贡献与反馈

- 发现文档错误、实验脚本在 Flink 2.3.1 上无法运行，或希望补充新章节，欢迎提交 Issue / PR。
- 提交前请确认：SQL 脚本已在 `docker compose` 环境验证；Java 代码已通过 `mvn test`；文档包含“学习目标 / 实验 / 自测 / 官方参考”。
