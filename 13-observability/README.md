# 第 13 章 监控与可观测性

> 所属阶段：阶段三 · 生产实战 ｜ 难度：⭐⭐ ｜ 前置章节：[第 03 章 环境搭建与快速上手](../03-quickstart/README.md)、[第 08 章 Checkpoint、Savepoint 与 Exactly-Once](../08-checkpoint/README.md)

## 学习目标

学完本章，你将能够：

- 说清可观测性三支柱（指标、日志、链路）在 Flink 中的落地方式
- 熟练使用 Web UI 查看作业拓扑、Checkpoint、反压与关键指标
- 理解 Flink Metrics 体系：Metric 类型、MetricGroup 层级与 Prometheus 命名规则
- 配置 Prometheus Reporter，并用 PromQL 查询 Flink 核心指标
- 启动 Prometheus + Grafana 监控栈，在 `Flink Labs Overview` 面板中观察指标
- 在作业中注册自定义 Counter / Gauge，并在 Prometheus 中验证上报
- 编写 3 条以上告警规则，掌握日志排查入口与指标、日志联动方法

## 本章导读

作业能跑起来只是第一步，生产环境更关心：**作业是否健康、是否变慢、Checkpoint 是否正常、是否即将 OOM、出现问题时如何快速定位**。这就是监控与可观测性要解决的问题。

Flink 自带 Web UI 与 Metrics 体系，并提供 Prometheus Reporter；本课程在 Docker Compose 中提供了可选的 Prometheus + Grafana 监控栈（`--profile monitoring`）与预置面板 `Flink Labs Overview`。本章先看 Web UI 与 Metrics 体系，再启动监控栈、提交带自定义指标的作业，最后编写告警规则。

```mermaid
flowchart LR
    subgraph Cluster["Flink 集群"]
        JM["JobManager<br/>:9249 /metrics"]
        TM["TaskManager<br/>:9249 /metrics"]
        Job["作业指标<br/>Checkpoint / 吞吐 / 繁忙度 / 自定义指标"]
        JM --- Job
        TM --- Job
    end
    Prom["Prometheus<br/>localhost:9090<br/>每 5 秒抓取"]
    Graf["Grafana<br/>localhost:3000<br/>Flink Labs Overview"]
    Logs["日志<br/>docker compose logs<br/>jobmanager / taskmanager"]
    JM -->|"flink_* 指标"| Prom
    TM -->|"flink_* 指标"| Prom
    Prom --> Graf
    Graf --> User["开发 / 运维"]
    Logs --> User
```

## 核心概念

### 1. 可观测性三支柱与 Flink

| 支柱 | 回答的问题 | Flink 中的落地 |
| --- | --- | --- |
| Metrics（指标） | 系统“怎么样”：吞吐、延迟、资源、Checkpoint 趋势 | Flink Metrics + Prometheus Reporter + Prometheus / Grafana |
| Logging（日志） | “发生了什么”：异常栈、失败原因、关键事件 | Log4j2 日志，`docker compose logs jobmanager / taskmanager` |
| Tracing（链路追踪） | “请求经过哪里”：跨系统调用链与耗时 | 可结合外部链路追踪方案，本课程聚焦指标与日志 |

三者的典型联动：**指标发现异常**（Checkpoint 耗时升高、Task 持续繁忙、堆内存上升）→ **日志与 Web UI 定位原因**（异常栈、反压、GC）→ **告警与面板闭环**。

### 2. Web UI 关键视图

Web UI（<http://localhost:8081>）是排障第一入口：

| 视图 | 位置 | 关注点 |
| --- | --- | --- |
| Overview | 首页 | TaskManager 数量、Slot 总数/可用数、运行中作业数 |
| Running / Completed Jobs | 首页 | 作业状态、运行时长、失败与取消记录 |
| Job Overview | 作业详情 → Overview | 拓扑图、并行度、算子链、记录数/字节数 |
| Checkpoints | 作业详情 → Checkpoints | 最近一次耗时、大小、对齐时间、历史趋势与失败原因 |
| BackPressure | 作业详情 → BackPressure | 各算子反压比例（第 12 章） |
| Metrics | 作业详情 → Metrics | 算子吞吐、`busyTimeMsPerSecond`、JVM、Checkpoint 指标 |
| Exceptions | 作业详情 → Exceptions | 异常栈与失败 Task 信息 |

> Web UI 适合即时排障；历史趋势、跨作业对比与告警需要 Prometheus + Grafana。

### 3. Flink Metrics 体系

**Metric 类型**：

| 类型 | 语义 | 示例 |
| --- | --- | --- |
| Counter | 单调递增的计数 | 已处理记录数、已发送记录数 |
| Gauge | 瞬时值 | 当前堆内存使用量、最新累计金额 |
| Meter | 速率（事件数/时间） | 每秒记录数 |
| Histogram | 分布统计（计数、最小/最大/均值/分位数） | 延迟分布（需 Reporter 支持） |

**MetricGroup 层级与命名**：Flink 指标按作用域分组，例如 JobManager / TaskManager 系统指标，以及作业级 `job`、任务级 `task`、算子级 `operator`、子任务 `subtask_index` 等。Prometheus Reporter 会把层级拼接为下划线形式并加上 `flink_` 前缀，例如：

```text
taskmanager.job.task.operator.numRecordsInPerSecond
  → flink_taskmanager_job_task_operator_numRecordsInPerSecond
```

同时会附带 `job_name`、`task_name`、`operator_name`、`subtask_index`、`host`、`instance` 等标签，因此聚合查询常需要 `sum by (...)` 或 `max by (...)`。

**自定义指标注册**：在算子 `open(OpenContext)` 中通过 `getRuntimeContext().getMetricGroup()` 注册 `counter(...)` 或 `gauge(...)`，按 Subtask 维度上报。

### 4. 已验证的核心指标

| 指标 | 来源 | 含义 |
| --- | --- | --- |
| `flink_jobmanager_job_lastCheckpointDuration` | JobManager | 最近一次 Checkpoint 耗时（毫秒） |
| `flink_jobmanager_job_lastCheckpointSize` | JobManager | 最近一次 Checkpoint 大小（字节） |
| `flink_taskmanager_job_task_operator_numRecordsInPerSecond` | TaskManager | 算子每秒输入记录数 |
| `flink_taskmanager_job_task_operator_numRecordsOutPerSecond` | TaskManager | 算子每秒输出记录数 |
| `flink_taskmanager_job_task_busyTimeMsPerSecond` | TaskManager | Task 每 1000 毫秒中忙碌的毫秒数 |
| `flink_taskmanager_Status_JVM_Memory_Heap_Used` | TaskManager | JVM 堆内存已使用字节数 |
| `flink_jobmanager_numRegisteredTaskManagers` | JobManager | 已注册的 TaskManager 数量 |
| `flink_jobmanager_numRunningJobs` | JobManager | 运行中的作业数量 |

使用前提：

- `lastCheckpoint*` 只在作业开启 Checkpoint 且至少完成过一次 Checkpoint 后才有数据；
- 算子级指标需要作业正在运行且有数据流经对应算子；
- 作业取消后，作业级指标会随之消失；指标名区分大小写。

### 5. Prometheus + Grafana 监控栈

本课程 `docker/docker-compose.yml` 提供可选的监控组件：

| 组件 | 容器名 | 访问地址 | 说明 |
| --- | --- | --- | --- |
| Prometheus | `flink-prometheus` | <http://localhost:9090> | 抓取 Flink 指标、执行 PromQL、评估告警规则 |
| Grafana | `flink-grafana` | <http://localhost:3000>（admin / admin） | 预置面板，可视化查询结果 |

启动方式：

```bash
cd docker
docker compose --profile monitoring up -d
```

**Flink 侧 Reporter 配置**：自定义镜像已加入 `flink-metrics-prometheus-2.3.1.jar`，JobManager 与 TaskManager 的 `FLINK_PROPERTIES` 中均配置了：

```yaml
metrics.reporter.prom.factory.class: org.apache.flink.metrics.prometheus.PrometheusReporterFactory
metrics.reporter.prom.port: 9249
```

**Prometheus 抓取配置**（[prometheus.yml](../docker/prometheus/prometheus.yml)）：

```yaml
global:
  scrape_interval: 5s
  evaluation_interval: 5s

scrape_configs:
  - job_name: flink
    metrics_path: /metrics
    static_configs:
      - targets:
          - jobmanager:9249
          - taskmanager:9249
        labels:
          cluster: flink-labs
```

```mermaid
flowchart LR
    Flink["Flink JobManager / TaskManager<br/>:9249 /metrics"] --> Prom["Prometheus<br/>localhost:9090"]
    Prom --> Graf["Grafana<br/>localhost:3000"]
    Prom --> Rules["告警规则<br/>每 5 秒评估"]
    Flink --> Logs["日志<br/>docker compose logs"]
```

**Grafana 预置面板**：数据源已预置为 Prometheus（uid `prometheus`，地址 `http://prometheus:9090`），仪表盘位于 `Flink` 文件夹下的 **Flink Labs Overview**（uid `flink-labs-overview`，刷新间隔 5 秒）：

| 面板 | 使用的指标 / PromQL | 观察要点 |
| --- | --- | --- |
| 最近一次 Checkpoint 耗时 | `flink_jobmanager_job_lastCheckpointDuration` | 单位毫秒；持续升高说明状态变大、反压或存储慢 |
| 最近一次 Checkpoint 大小 | `flink_jobmanager_job_lastCheckpointSize` | 状态规模趋势；突然增大需排查状态泄漏 |
| 算子吞吐（条/秒） | `sum by (job_name, operator_name) (flink_taskmanager_job_task_operator_numRecordsInPerSecond)` 与 `...numRecordsOutPerSecond` | 输入/输出吞吐是否匹配、是否突降 |
| Task 繁忙度 | `max by (job_name, task_name) (flink_taskmanager_job_task_busyTimeMsPerSecond)` | 接近或超过 900 需关注（第 12 章） |
| TaskManager JVM 堆内存使用 | `flink_taskmanager_Status_JVM_Memory_Heap_Used` | 堆使用趋势、是否接近上限与频繁 GC |
| 集群概览 | `flink_jobmanager_numRegisteredTaskManagers`、`flink_jobmanager_numRunningJobs` | TaskManager 是否掉线、运行作业数量 |

### 6. 自定义指标

实验代码 [MetricsJob.java](../java-labs/src/main/java/com/flinkdocs/ch13/MetricsJob.java) 从 Kafka 主题 `user-events` 读取 `user,amount` 格式的消息，按用户累计金额，并注册自定义 Counter 与 Gauge：

```java
public static class MetricsFunction extends KeyedProcessFunction<String, UserEvent, String> {
    private transient ValueState<Double> totalState;
    private transient Counter eventCounter;
    private transient volatile double latestTotal;

    @Override
    public void open(OpenContext openContext) {
        totalState = getRuntimeContext().getState(new ValueStateDescriptor<>("total", Double.class));
        eventCounter = getRuntimeContext().getMetricGroup().counter("processed_events");
        getRuntimeContext().getMetricGroup().gauge("latest_user_total",
                (Gauge<Double>) () -> latestTotal);
    }

    @Override
    public void processElement(UserEvent value, Context ctx, Collector<String> out)
            throws Exception {
        double total = totalState.value() == null ? 0.0 : totalState.value();
        total += value.amount;
        totalState.update(total);
        latestTotal = total;
        eventCounter.inc();
        out.collect(String.format("user=%s total=%.2f", ctx.getCurrentKey(), total));
    }
}
```

要点：

- 在 `open(OpenContext)` 中注册指标，避免每条记录重复注册；
- `counter("processed_events")` 每处理一条记录调用 `inc()`；`gauge("latest_user_total", ...)` 返回瞬时累计值，字段使用 `volatile` 保证可见性；
- 指标名称建议使用小写字母与下划线；不要将 `user_id` 这类高基数值作为指标标签，以免产生大量时间序列；
- 自定义指标位于算子作用域下，完整 Prometheus 指标名会包含作业、任务、算子等前缀，因此**建议在 Prometheus 中搜索包含 `processed_events` 的指标**（如 `{__name__=~".*processed_events.*"}`），而不要写死完整名称；`latest_user_total` 同理。

### 7. 日志与告警规则

**日志**：Flink 使用 Log4j2 管理日志，本地环境通过 Docker 查看：

```bash
cd docker
docker compose logs -f jobmanager
docker compose logs -f taskmanager
```

常见排查关键字：

| 日志关键字 | 可能原因 |
| --- | --- |
| `Checkpoint expired before completing` | Checkpoint 超时：反压、状态大、对齐慢、存储慢 |
| `Checkpoint ... failed` | Checkpoint 失败：存储不可用、权限、状态异常 |
| `java.lang.OutOfMemoryError` | 堆内存或元空间不足：状态过大、对象泄漏、内存分配不合理 |

生产环境通常会集中收集日志、设置滚动与保留策略；Log4j2 配置文件位于 Flink 发行包 `conf/` 目录（如 `log4j2.properties`），可通过挂载覆盖或调整日志级别，具体以官方文档为准。

**告警规则**：Prometheus 通过 rule 文件定义告警表达式。以下是 3 条基于已验证指标的示例规则：

```yaml
groups:
  - name: flink-labs
    rules:
      - alert: FlinkCheckpointSlow
        expr: flink_jobmanager_job_lastCheckpointDuration > 30000
        for: 2m
        labels:
          severity: warning
        annotations:
          summary: "Flink 作业 Checkpoint 耗时过高"
          description: "作业 {{ $labels.job_name }} 最近一次 Checkpoint 耗时超过 30 秒"
      - alert: FlinkTaskBusyHigh
        expr: max by (job_name, task_name) (flink_taskmanager_job_task_busyTimeMsPerSecond) > 900
        for: 5m
        labels:
          severity: warning
        annotations:
          summary: "Flink Task 繁忙度过高"
          description: "作业 {{ $labels.job_name }} 的 Task {{ $labels.task_name }} 持续繁忙"
      - alert: FlinkTaskManagerDown
        expr: flink_jobmanager_numRegisteredTaskManagers < 1
        for: 1m
        labels:
          severity: critical
        annotations:
          summary: "Flink 没有可用的 TaskManager"
          description: "已注册 TaskManager 数量小于 1，集群无法正常调度作业"
```

> 本实验环境的 `prometheus.yml` 未配置 `rule_files`，也未启动 Alertmanager；上述规则主要用于学习规则结构与验证表达式。生产环境需将规则文件挂载到 Prometheus 并通过 `rule_files` 加载，同时接入 Alertmanager 与通知渠道（邮件、IM 等）。阈值仅为示例，应按业务基线与 SLA 调整。

## 原理深入

### 1. 指标采集链路

Flink 的 MetricRegistry 收集系统指标与用户指标，PrometheusReporter（`PrometheusReporterFactory`）在 JobManager / TaskManager 的 9249 端口暴露 `/metrics`；Prometheus 每 5 秒抓取并存储为时间序列（指标名 + labels），Grafana 通过 PromQL 查询展示，Prometheus 每 5 秒评估告警规则。

- JobManager 与 TaskManager 各自暴露 9249 端口，Prometheus 通过 Docker 网络中的容器名 `jobmanager:9249`、`taskmanager:9249` 抓取；宿主机无需映射 9249；
- 每个指标带有多维标签，因此查询时需要明确聚合维度，例如 `sum by (job_name, operator_name)` 或 `max by (job_name, task_name)`；
- 指标只在对应组件或作业存在时暴露：作业取消后作业级指标消失；`lastCheckpoint*` 需要 Checkpoint 完成；自定义指标需要算子在 `open` 中注册并运行；
- Prometheus 抓取间隔为 5 秒，刚启动或刚产生指标时需等待一个抓取周期。

### 2. Counter、Gauge 与聚合注意事项

- **Counter** 是累计值，进程重启后归零，适合统计“处理了多少条”；趋势分析通常关注其增长速率，可用 `rate()` / `increase()` 计算；
- **Gauge** 是瞬时值，适合“当前堆内存”“最新累计金额”等；多个 Subtask 上报的 Gauge 需要明确聚合方式（`sum`、`max`、`avg`），否则面板上会出现多条子任务曲线。

### 3. 指标与日志的联动排查

以“作业变慢”为例：

1. 在 Grafana 面板或 Prometheus 中看到 `flink_taskmanager_job_task_busyTimeMsPerSecond` 持续超过 900、`numRecordsInPerSecond` 下降；
2. 打开 Web UI 的 BackPressure 面板定位反压算子，结合第 12 章方法判断是倾斜、状态访问还是下游慢，并查看 `flink_jobmanager_job_lastCheckpointDuration` / `Size` 判断是否同时出现 Checkpoint 异常；
3. 在 `docker compose logs taskmanager` / `jobmanager` 中搜索异常栈、`Checkpoint expired`、`OutOfMemoryError` 等关键字定位根因；修复后回归观察指标是否恢复，并补充或调整告警规则。

## 动手实验

以下命令默认在仓库 `docker/` 目录执行（Java 本地运行在 `java-labs/` 目录执行）。若尚未启动核心服务，先执行 `docker compose up -d --build`。

### 实验 1：启动监控栈并验证

```bash
cd docker
docker compose --profile monitoring up -d
docker compose ps
```

预期 `flink-prometheus` 与 `flink-grafana` 均为 `Up`。验证：

1. 打开 <http://localhost:9090/targets>：`flink` 抓取任务下的 `jobmanager:9249` 与 `taskmanager:9249` 两个 target 均为 `UP`；
2. 打开 <http://localhost:3000>，使用 `admin` / `admin` 登录，进入 **Dashboards → Flink → Flink Labs Overview**。

### 实验 2：提交 MetricsJob 并产生自定义指标

**步骤 1：创建主题 `user-events`**

```bash
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:29092 \
  --create --if-not-exists --topic user-events --partitions 3 --replication-factor 1
```

**步骤 2：打包并提交 MetricsJob**

```bash
cd java-labs
mvn -q clean package -DskipTests

cd ../docker
docker compose exec jobmanager ./bin/flink run -c com.flinkdocs.ch13.MetricsJob \
  /opt/flink/java-labs/target/flink-labs-1.0.0.jar kafka:29092
```

代码：[MetricsJob.java](../java-labs/src/main/java/com/flinkdocs/ch13/MetricsJob.java)、事件类 [UserEvent.java](../java-labs/src/main/java/com/flinkdocs/common/UserEvent.java)。作业从 `latest` 位点开始消费 `user-events`，因此需要先提交作业再生产消息；作业开启 5 秒 Checkpoint，并在控制台打印 `metrics>` 前缀的结果。

**步骤 3：向 `user-events` 生产消息**

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:29092 --topic user-events
```

逐行输入并回车（完成后按 `Ctrl+C` 退出）：

```text
alice,100
bob,50
alice,200
```

查看 TaskManager 日志确认作业处理了消息：

```bash
docker compose logs taskmanager | grep 'metrics>'
# metrics> user=alice total=100.00
# metrics> user=bob total=50.00
# metrics> user=alice total=300.00
```

**步骤 4：在 Prometheus 中查询指标**

打开 <http://localhost:9090>，在查询框依次执行（等待 5~10 秒让 Prometheus 完成抓取）：

| 查询 | 观察内容 |
| --- | --- |
| `flink_jobmanager_numRegisteredTaskManagers` | 已注册 TaskManager 数量，本环境应为 1 |
| `flink_jobmanager_numRunningJobs` | 运行中的作业数量，应至少为 1 |
| `flink_jobmanager_job_lastCheckpointDuration` | MetricsJob 的 Checkpoint 耗时（毫秒） |
| `flink_jobmanager_job_lastCheckpointSize` | MetricsJob 的 Checkpoint 大小（字节） |
| `flink_taskmanager_job_task_operator_numRecordsInPerSecond` | 算子每秒输入记录数 |
| `flink_taskmanager_job_task_operator_numRecordsOutPerSecond` | 算子每秒输出记录数 |
| `flink_taskmanager_job_task_busyTimeMsPerSecond` | Task 繁忙度 |
| `flink_taskmanager_Status_JVM_Memory_Heap_Used` | TaskManager JVM 堆内存使用量 |
| `{__name__=~".*processed_events.*"}` | 搜索自定义 Counter `processed_events`，观察其值随消息增加 |
| `{__name__=~".*latest_user_total.*"}` | 搜索自定义 Gauge `latest_user_total`，观察最新累计值 |

> 自定义指标的完整名称由 Reporter 根据作用域生成，请以搜索到的实际名称为准；作业取消后这些指标会消失。

**步骤 5：在 Grafana 中查看预置面板**（进入 **Flink Labs Overview**，确认 6 个面板均有数据）

- 最近一次 Checkpoint 耗时 / 大小：观察 MetricsJob 的 Checkpoint 趋势；
- 算子吞吐（条/秒）：查看 `IN` / `OUT` 曲线；
- Task 繁忙度：数值远低于 900 说明当前负载很轻；
- TaskManager JVM 堆内存使用：观察堆使用趋势；
- 集群概览：TaskManager 数量与运行作业数量。

也可以在 **Explore** 中选择 Prometheus 数据源，输入 `{__name__=~".*processed_events.*"}` 查看自定义指标。

**步骤 6：取消作业**

```bash
docker compose exec jobmanager ./bin/flink list -r
docker compose exec jobmanager ./bin/flink cancel <job-id>
```

### 实验 3：编写并验证告警规则

将“核心概念 · 告警规则”中的 3 条规则（`FlinkCheckpointSlow`、`FlinkTaskBusyHigh`、`FlinkTaskManagerDown`）整理为规则文件，并先在 Prometheus 的 **Graph** 页面逐条执行 `expr` 表达式，确认语法正确且能返回预期结果（例如 `flink_jobmanager_numRegisteredTaskManagers < 1` 当前应无结果，因为 TM 数量为 1）。本实验环境未加载 `rule_files`，若要在本地看到告警生效，可参考 Prometheus 官方文档在 `prometheus.yml` 中加载规则文件并重启 Prometheus，再接入 Alertmanager 与通知渠道。

> 验收要求：能独立写出至少 3 条基于 Flink 指标的告警规则，并说明每条规则对应的故障场景与阈值依据。

## 最佳实践 / 进阶技巧

- **分层监控**：集群层（TaskManager 数量、Slot）→ 作业层（运行状态、Checkpoint、重启次数）→ 算子层（吞吐、繁忙度、反压）→ 业务层（自定义指标，如处理量、异常订单数）。
- **告警分级与阈值基线**：区分 warning / critical；阈值基于历史基线与 SLA，避免过低导致告警疲劳；每条告警配套 Runbook（排查步骤与负责人）。
- **Counter 看速率、Gauge 看瞬时值**：Counter 用 `rate()` / `increase()` 观察趋势；Gauge 明确聚合方式，避免多条 Subtask 曲线混淆。
- **自定义指标要克制**：只注册有业务价值的指标；不要把 `user_id`、订单号等高基数值作为标签，防止时间序列爆炸；指标名称统一小写加下划线。
- **Checkpoint 监控优先**：`lastCheckpointDuration`、`lastCheckpointSize` 与 Checkpoint 失败次数是判断作业健康度的核心信号，建议纳入第一批告警。

## 常见坑与排查

| 现象 | 原因与处理 |
| --- | --- |
| Prometheus Targets 显示 `DOWN` | 未启动监控 profile，或容器不在同一网络；执行 `docker compose --profile monitoring up -d`，用 `docker compose ps` 与 `docker compose logs prometheus` 排查 |
| Grafana 面板没有数据 | 先提交并运行作业，等待 5~10 秒抓取周期；确认面板时间范围；确认数据源为预置 Prometheus；`lastCheckpoint*` 需 Checkpoint 已完成 |
| 告警规则没有生效 | 本实验环境未配置 `rule_files` 且未启动 Alertmanager；需在生产环境加载规则文件并配置通知渠道；可先用 Prometheus Graph 页面验证表达式 |

## 本章小结

- 可观测性由 Metrics、Logs、Tracing 三支柱构成；本课程聚焦 Flink Metrics 与日志，配合 Prometheus + Grafana 形成监控与告警闭环。Web UI 适合即时查看拓扑、Checkpoint、BackPressure 与 Metrics；历史趋势与告警需要 Prometheus。Flink Metrics 按 MetricGroup 组织，Prometheus Reporter 在 JobManager / TaskManager 的 9249 端口暴露 `/metrics`，指标名经规范化并附带 job、task、operator、subtask 等标签。
- 已验证核心指标：`flink_jobmanager_job_lastCheckpointDuration`、`flink_jobmanager_job_lastCheckpointSize`、`flink_taskmanager_job_task_operator_numRecordsInPerSecond`、`flink_taskmanager_job_task_operator_numRecordsOutPerSecond`、`flink_taskmanager_job_task_busyTimeMsPerSecond`、`flink_taskmanager_Status_JVM_Memory_Heap_Used`、`flink_jobmanager_numRegisteredTaskManagers`、`flink_jobmanager_numRunningJobs`。
- 自定义 Counter / Gauge 在 `open(OpenContext)` 中通过 `getRuntimeContext().getMetricGroup()` 注册；在 Prometheus 中搜索包含 `processed_events`、`latest_user_total` 的指标，以实际名称为准。
- 监控栈通过 `docker compose --profile monitoring up -d` 启动，Grafana 预置 `Flink Labs Overview` 面板；告警规则用 PromQL 编写，生产环境需配置 `rule_files` 与 Alertmanager。

## 自测题

1. **选择题**：本课程 Flink 集群中 Prometheus 抓取指标的端口是？
   A. 8081　B. 9090　C. 9249　D. 3000

2. **简答题**：自定义 Counter 与 Gauge 应如何注册？为什么在 Prometheus 中建议搜索包含 `processed_events` 的指标，而不是写死完整指标名？

3. **操作题**：写出 3 条告警规则的 PromQL 表达式：Checkpoint 耗时超过 30 秒、Task 繁忙度超过 900、已注册 TaskManager 数量小于 1。

4. **简答题**：如何启动本课程的监控栈？Prometheus、Grafana 的访问地址与预置面板在哪里？Grafana 面板无数据时如何排查？

<details>
<summary>参考答案</summary>

1. **C**。Flink 的 Prometheus Reporter 在 JobManager 与 TaskManager 的 `9249` 端口暴露 `/metrics`；8081 是 Web UI，9090 是 Prometheus，3000 是 Grafana。
2. 在算子的 `open(OpenContext)` 中通过 `getRuntimeContext().getMetricGroup().counter("processed_events")` 注册 Counter，通过 `.gauge("latest_user_total", ...)` 注册 Gauge；在处理逻辑中调用 `counter.inc()`、更新 Gauge 返回值。因为 Prometheus Reporter 会把 MetricGroup 作用域拼接进指标名并做规范化（还可能带 `_total` 等后缀），完整名称会随作业、任务、算子变化，所以用包含关键字的正则搜索更可靠。
3. 示例：

```promql
flink_jobmanager_job_lastCheckpointDuration > 30000
max by (job_name, task_name) (flink_taskmanager_job_task_busyTimeMsPerSecond) > 900
flink_jobmanager_numRegisteredTaskManagers < 1
```

4. 在 `docker/` 目录执行 `docker compose --profile monitoring up -d`；Prometheus 访问 <http://localhost:9090>，Grafana 访问 <http://localhost:3000>（admin / admin），预置面板位于 **Dashboards → Flink → Flink Labs Overview**。无数据时：确认监控容器已启动、Prometheus Targets 为 UP；确认已提交并运行作业、等待至少一个抓取周期（5 秒）；检查面板时间范围与数据源；`lastCheckpoint*` 需要作业开启 Checkpoint 并完成过一次 Checkpoint。

</details>

## 官方参考

- Flink 2.3 文档 · Metrics 体系：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/ops/metrics/>
- Flink 2.3 文档 · Metric Reporters：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/deployment/metric_reporters/>
- Flink 2.3 文档 · Checkpoint 监控：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/ops/monitoring/checkpoint_monitoring/>
- Flink 2.3 文档 · 日志配置：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/deployment/advanced/logging/>
- Flink 2.3 文档 · 反压监控：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/ops/monitoring/back_pressure/>
- Prometheus 文档 · 告警规则：<https://prometheus.io/docs/prometheus/latest/configuration/alerting_rules/>
