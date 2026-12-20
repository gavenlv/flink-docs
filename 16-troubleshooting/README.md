# 第 16 章 故障排查手册

> 所属阶段：阶段三 · 生产实战 ｜ 难度：⭐⭐⭐ ｜ 前置章节：[第 08 章 Checkpoint、Savepoint 与 Exactly-Once](../08-checkpoint/README.md)、[第 12 章 性能调优](../12-performance/README.md)、[第 13 章 监控与可观测性](../13-observability/README.md)、[第 14 章 部署与运维](../14-deployment/README.md)

## 学习目标

学完本章，你将能够：

- 按“现象 → 可能原因 → 定位手段 → 解决方案”的路径排查 Flink 常见故障
- 熟练使用 Web UI、REST API、日志与 Prometheus 指标收集排障证据
- 定位 JobManager / TaskManager OOM、容器被杀、Checkpoint 失败与变慢
- 通过反压指标与网络缓冲机制定位性能瓶颈，解释数据延迟与 Kafka 消费 lag
- 处理状态恢复失败、Savepoint 兼容性、序列化异常等开发与上线期问题
- 排查 Kafka Exactly-Once 事务超时、网络地址、连接器缺失、类加载等典型异常
- 识别 Watermark 不推进、时间时区与数据倾斜导致的业务结果异常

## 本章导读

故障排查的核心不是“背错误信息”，而是**建立从现象到证据的映射**：先看作业状态与异常栈，再看 Checkpoint 与反压，最后看资源与外部系统。多数 Flink 故障都能归入五类：**资源（OOM / 容器被杀）、状态与 Checkpoint、性能（反压 / 倾斜）、外部系统（Kafka / 存储 / 网络）、开发期问题（序列化 / 类加载 / 连接器）**。

```mermaid
flowchart TD
    Start["作业异常 / 延迟 / 结果不对"] --> Q1{"作业状态？"}
    Q1 -->|"FAILED / RESTARTING"| Ex["看 Exceptions 第一个 Caused by"]
    Q1 -->|"RUNNING 但延迟"| Q2{"Checkpoint 正常？"}
    Q2 -->|"失败 / 超时 / 变慢"| CP["查 Checkpoint 耗时、对齐、大小、存储"]
    Q2 -->|"正常"| Q3{"反压？"}
    Q3 -->|"有反压"| BP["找 busy 最高的算子，查倾斜与下游"]
    Q3 -->|"无反压"| Q4{"Kafka lag？"}
    Q4 -->|"有 lag"| SRC["查 Source 并行度、分区数与分区倾斜"]
    Q4 -->|"无 lag"| Time["查 Watermark、时区、窗口与业务逻辑"]
    Ex --> Res["收集日志 / 指标 → 验证假设 → 修复"]
    CP --> Res
    BP --> Res
    SRC --> Res
    Time --> Res
```

## 核心概念

### 一、排障方法论：先止损、再定位、后修复

1. **止损**：评估影响面，必要时回滚镜像、取消异常作业、从 Savepoint 恢复，或降级下游；
2. **收集证据**：变更记录、故障时间线、异常栈、Checkpoint 历史、关键指标、日志；
3. **提出假设**：按“资源 → 状态 → 性能 → 外部系统 → 代码”的顺序逐个排除；
4. **验证假设**：用指标、日志、最小复现实验证实，而不是凭经验直接改配置；
5. **修复、回归与复盘**：验证作业状态、Checkpoint、延迟与业务结果，记录根因并把新故障补充进团队 Runbook。

> **原则**：异常栈里的第一个 `Caused by` 往往最接近根因；不要只盯最后一行报错。

### 二、工具箱：Web UI、REST、日志、Metrics 与容器

| 工具 | 看什么 | 入口 / 命令 |
| --- | --- | --- |
| Web UI | 作业状态、拓扑、异常、Checkpoint、反压、Watermark | <http://localhost:8081> |
| REST API | 作业列表、异常、反压、配置、TaskManager 信息 | `curl http://localhost:8081/jobs` 等 |
| JobManager 日志 | 作业提交、调度、Checkpoint 协调、重启决策 | `docker compose logs -f jobmanager` |
| TaskManager 日志 | Task 异常栈、用户代码异常、`print` 输出 | `docker compose logs -f taskmanager` |
| Prometheus / Grafana | 指标趋势、反压、Checkpoint 时长、GC、重启次数 | <http://localhost:9090> / <http://localhost:3000> |
| 容器状态 | 是否被 OOMKill、退出码、资源占用 | `docker compose ps`、`docker inspect`、`docker stats` |

常用 REST 端点（Flink REST API v1）：

```bash
curl -s http://localhost:8081/jobs
curl -s http://localhost:8081/jobs/<job-id>/exceptions
curl -s http://localhost:8081/jobs/<job-id>/vertices/<vertex-id>/backpressure
curl -s http://localhost:8081/taskmanagers
curl -s http://localhost:8081/jobmanager/config
```

Prometheus 中重点关注的指标（第 13 章监控栈）：

| 指标 | 含义 | 异常信号 |
| --- | --- | --- |
| `flink_jobmanager_job_lastCheckpointDuration` | 最近一次 Checkpoint 耗时 | 持续接近超时时间 |
| `flink_jobmanager_job_lastCheckpointSize` | 最近一次 Checkpoint 大小 | 持续增长 |
| `flink_taskmanager_job_task_busyTimeMsPerSecond` | Task 忙碌时间占比 | 某 Subtask 长期接近 1000 |
| `flink_taskmanager_job_task_backPressuredTimeMsPerSecond` | Task 被反压时间占比 | 上游长期偏高 |

### 三、Web UI 关键页面速览

| 页面 | 用途 |
| --- | --- |
| Overview / Jobs | 集群 Slot、TM 数量与资源；作业状态、重启次数、耗时 |
| Job → Overview | 拓扑图，每算子并行度、收发记录数/字节数、反压标记 |
| Job → Exceptions | 根因异常栈（含历史异常），排障第一入口 |
| Job → Checkpoints | 成功/失败次数、耗时、大小、对齐时间、失败原因 |
| Job → Back Pressure | 各 Subtask 反压状态（LOW / HIGH） |
| Job → Watermarks / Metrics | 当前 Watermark；算子级指标（records、busy、backpressure、GC 等） |

## 原理深入

### 1. 反压的形成与传播（credit-based flow control）

Flink 1.5 之后采用**信用制（credit-based）流控**：下游 `SingleInputGate` 的输入缓冲（由 `NetworkBufferPool` / `LocalBufferPool` 分配 `MemorySegment`）有空闲时，向上游 `ResultPartition` 发放 credit；上游只有拿到 credit 才能发送数据。

当下游算子处理变慢时：

1. 下游输入缓冲被占满，不再发放 credit；
2. 上游 `ResultPartition` 的缓冲被写满，无法继续接收新数据；
3. 上游算子（最终到 Source）被阻塞，表现为反压；
4. 如果 Source 也处理不动，就会出现 Kafka 消费 lag 或上游数据堆积。

```mermaid
flowchart RL
    S["Source"] --> A["Operator A"]
    A --> B["Operator B（慢）"]
    B --> C["Sink"]
    C -.->|"credit 耗尽，停止发放"| B
    B -.->|"输入缓冲满"| A
    A -.->|"输出缓冲满，阻塞"| S
```

![反压：下游处理慢如何向上游传播（动图）](../assets/animations/backpressure.gif)

> **动图演示**：反压从慢下游逐级传播到 Source 的过程，以及缓冲区、credit 与发送速率的变化（与第 12 章共用同一张动图）。

**定位思路**：从 Sink 往 Source 方向找**第一个 busyTimeMsPerSecond 高、而 backPressuredTimeMsPerSecond 低**的算子，它通常就是瓶颈；若所有算子 busy 都高，考虑并行度不足或资源不足；若单个 Subtask busy 高、其他很低，优先怀疑数据倾斜。

### 2. Checkpoint 失败与变慢的原因

| 根因类别 | 机制 | 典型表现 |
| --- | --- | --- |
| 对齐慢 | Barrier 需要等待所有输入通道对齐，慢通道 / 反压 / 倾斜拖长对齐时间 | `checkpointAlignmentTime` 高、Checkpoint 超时 |
| 状态大 | 无界状态、未设 TTL、窗口 / Join 状态膨胀、去重状态不清理 | Checkpoint 大小持续增长、耗时变长、GC 频繁 |
| 外部存储 | 对象存储 / HDFS 延迟高、权限错误、限流、目录不可写 | Checkpoint 失败、IOException、超时 |
| 资源不足 | 堆内存 / 网络缓冲不足、GC 停顿、CPU 饱和 | 反压、`OutOfMemoryError`、Checkpoint 超时 |
| 并发与间隔 | `max-concurrent-checkpoints`、`min-pause` 设置不合理，Checkpoint 排队 | 连续失败或间隔被拉长 |

常用配置（第 08 章已系统讲解）：`execution.checkpointing.interval`、`execution.checkpointing.timeout`、`execution.checkpointing.min-pause`、`execution.checkpointing.tolerable-failed-checkpoints`、`execution.checkpointing.unaligned.enabled`、`execution.checkpointing.externalized-checkpoint-retention`，以及 RocksDB / ForSt 的增量 Checkpoint。

### 3. OOM 与容器被杀

Flink 进程内存分为多个区域，OOM 可能发生在不同位置：

| 区域 | 常见原因 | 典型日志 / 现象 |
| --- | --- | --- |
| JVM 堆（JM） | 作业数过多、Checkpoint 元数据、大状态协调 | `java.lang.OutOfMemoryError: Java heap space` |
| JVM 堆（TM） | HashMap 状态后端大状态、大窗口、大对象、GC 停顿 | `Java heap space`，GC 时间飙升 |
| 堆外 / Direct 内存 | 网络缓冲、Netty、用户代码 DirectByteBuffer | `Direct buffer memory` |
| Metaspace | 动态类加载、大量 UDF / 反射 | `Metaspace` |
| Managed / Native | RocksDB 等原生内存超出管理内存 | 进程 RSS 超限、容器被杀 |
| 容器整体 | 进程总内存超过容器 limit，被内核 OOMKill | `docker inspect` 中 `OOMKilled=true`，退出码 137 |

定位命令：

```bash
docker inspect --format '{{.State.OOMKilled}} exit={{.State.ExitCode}}' flink-taskmanager
docker stats --no-stream
docker compose logs --tail=200 taskmanager | grep -i -E 'OutOfMemory|Killed|GC overhead'
```

### 4. 频繁重启与重启策略

作业失败后会按重启策略重试，超过次数后进入 `FAILED`。常见重启策略配置键：

| 配置键 | 说明 |
| --- | --- |
| `restart-strategy.type` | `none`、`fixed-delay`、`exponential-delay`、`failure-rate` |
| `restart-strategy.fixed-delay.attempts` / `.delay` | 固定延迟重启次数与间隔 |
| `restart-strategy.failure-rate.max-failures-per-interval` / `.failure-rate-interval` / `.delay` | 失败率策略 |
| `restart-strategy.exponential-delay.*` | 指数退避策略（初始退避、最大退避、乘数、抖动等） |

> 默认重启策略与是否开启 Checkpoint 有关，且随版本可能调整，以官方 restart strategies 文档为准。本地第 08 章脚本使用 `fixed-delay`，最多 3 次、间隔 5 秒（见 [01-checkpoint-config.sql](../sql-labs/08-checkpoint/01-checkpoint-config.sql)）。

**判断方法**：若作业在 `RUNNING → RESTARTING → RUNNING` 之间循环，看 Exceptions 与 TM 日志定位每次失败的直接原因；不要只看重启次数，要看**第一次失败**的异常。

![故障恢复：从最近完成的 Checkpoint 恢复（动图）](../assets/animations/fault-recovery.gif)

> **动图演示**：Operator 失败 → 按重启策略重启 → 从最近完成的 Checkpoint 恢复状态与位点 → 重放未提交数据，恢复后结果不重不漏。

### 5. Watermark 不推进与窗口不触发

事件时间窗口只有在 `Watermark >= 窗口结束时间` 时才触发。常见原因：

- **没有声明事件时间 / Watermark**：SQL 未定义 `WATERMARK FOR ... AS ...`，或 DataStream 使用 `WatermarkStrategy.noWatermarks()`；
- **某个分区 / Source 空闲**：空闲分区不发送数据，拖住全局 Watermark；SQL 可配置 `table.exec.source.idle-timeout`，DataStream 可用 `withIdleness`；
- **乱序超过 Watermark 边界**：Watermark 推进快于数据到达，迟到数据被丢弃或进入 allowed lateness；
- **时间戳单位错误**：把秒当成毫秒，Watermark 停在 1970 年；
- **数据倾斜 / 反压**：某个 Subtask 处理慢，Watermark 被慢通道拖住。

**定位**：Web UI 的 Watermarks 页面查看每个算子/Subtask 当前 Watermark 是否停滞；检查源数据时间戳与 Watermark 生成策略。

### 6. 状态恢复失败与 Savepoint 兼容性

| 原因 | 说明 | 解决 |
| --- | --- | --- |
| 算子 UID 变化 | 未显式设置 `uid()`，拓扑变更后默认 UID 改变，状态无法映射 | 为有状态算子显式 `.uid("...")`，恢复时保持拓扑与 UID |
| 拓扑变更 | 新增 / 删除算子导致状态不匹配 | 确认移除算子时使用 `--allowNonRestoredState`（SQL：`execution.savepoint.ignore-unclaimed-state`）并评估丢状态 |
| 并行度 / 最大并行度 | 并行度超过 Savepoint 的最大并行度，或状态重分布失败 | 恢复并行度不超过原最大并行度；扩缩容前先 Savepoint |
| 状态后端 / 序列化不兼容 | 切换状态后端或修改 POJO / 状态类型导致无法反序列化 | 保持状态类型兼容；使用 State Processor API 或新作业迁移 |
| 路径 / 文件问题 | Savepoint 路径写错、文件不完整、存储不可访问 | 核对 `savepoint-xxxx/_metadata`；确认存储权限 |
| 恢复方式错误 | SQL 未在 INSERT 前设置 `execution.savepoint.path` | 先 `SET` 再提交；CLI 使用 `flink run -s <path>` |

### 7. 故障速查（现象 → 原因 → 定位 → 解决）

#### 资源与内存

| 现象 | 可能原因 | 定位手段 | 解决方案 |
| --- | --- | --- | --- |
| TaskManager 容器反复重启，退出码 137 | 进程内存超过容器 limit 被 OOMKill | `docker inspect` 看 `OOMKilled`；`docker stats` | 调大 `taskmanager.memory.process.size` 与容器 limit；减小状态或改 RocksDB / ForSt |
| 日志出现 `Java heap space` | 堆内存不足：大状态、大窗口、大对象 | TM 日志、GC 指标、Checkpoint 大小 | 增大 TM 堆内存、调并行度、状态 TTL、避免一次加载大维表 |
| `Direct buffer memory` / 网络缓冲不足 | 网络缓冲配置过小或泄漏 | 日志关键字 `network buffer` / `Direct buffer` | 调整 `taskmanager.memory.network.min/max`、`execution.buffer-timeout`，排查大对象 |
| JobManager OOM | 作业多、Checkpoint 元数据多、并发提交 | JM 日志、JM 内存监控 | 调大 `jobmanager.memory.process.size`；拆分集群；减少并发 |
| GC 频繁、延迟升高 | 堆内状态大、对象分配率高 | GC 指标、JVM 参数 | 改用 RocksDB / ForSt，调并行度，减少对象创建 |
| Slot 不足，作业一直等待调度 | TM 数量或 Slot 数不足，Slot 被占满 | Web UI Overview、`flink list -r` | 增加 TM / Slot；取消空闲作业 |

#### Checkpoint

| 现象 | 可能原因 | 定位手段 | 解决方案 |
| --- | --- | --- | --- |
| Checkpoint 超时 | 对齐慢、状态大、反压、外部存储慢 | Checkpoints 页面看耗时与对齐时间；反压页面；存储监控 | 调大 `execution.checkpointing.timeout`；开启 Unaligned Checkpoint；治理反压与倾斜；优化存储 |
| Checkpoint 持续失败后作业 FAILED | 目录不可写、权限不足、存储不可达 | JM 日志中的 IOException / AccessDenied；Checkpoints 页面失败原因 | 修正 `state.checkpoints.dir` 与权限；确认挂载 / 对象存储可用 |
| Checkpoint 大小持续增长 | 状态未清理：无 TTL、窗口 / Join 不回收、去重状态膨胀 | Checkpoint 大小趋势、状态算子 | 设置 State TTL、改用增量 Checkpoint、缩小窗口、开启 MiniBatch / 两阶段聚合 |
| Checkpoint 间隔远大于配置 | 上次 Checkpoint 未结束或 `min-pause` 过长 | Checkpoints 页面时间线 | 调整 `max-concurrent-checkpoints`、`min-pause`，解决慢 Checkpoint |
| Checkpoint 恢复后作业失败 | 状态与当前代码 / 拓扑不兼容 | Exceptions、Savepoint 元数据 | 参考上一节“状态恢复失败与 Savepoint 兼容性” |

#### 反压、延迟与 Kafka 消费

| 现象 | 可能原因 | 定位手段 | 解决方案 |
| --- | --- | --- | --- |
| 某算子反压 HIGH | 下游算子慢（外部 IO、序列化、计算重） | Web UI Back Pressure、busy / backPressured 指标 | 优化算子逻辑、批量 / 异步 IO、增加并行度、检查下游系统 |
| 单个 Subtask busy 100%，其他空闲 | 数据倾斜（热点 key、null key、分区不均） | 各 Subtask 的 records / busy 指标 | 加盐两阶段聚合、过滤空 key、调整 keyBy 策略（第 12 章） |
| 所有 Subtask busy 都高 | 并行度不足或资源不足 | CPU、busy 指标、Slot 使用率 | 增加并行度与 TM 资源；检查 GC 与锁竞争 |
| Kafka 消费 lag 持续增长 | 消费速度小于生产速度、分区数不足、Source 并行度低 | Kafka consumer group lag、Source records/s | 增加分区与 Source 并行度、优化下游、检查反压 |
| 数据延迟高但 Checkpoint 正常 | 下游输出慢、外部系统限流、窗口等待 Watermark | 算子 busy、下游写入耗时、Watermark | 优化 Sink 批量与并发、检查外部系统、调整 Watermark |
| 某些 Kafka 分区 lag 特别高 | 分区数据不均或 key 倾斜 | 按分区查看 Kafka offset lag | 重新设计分区 key、增加分区 |

#### 状态恢复、序列化与开发期异常

| 现象 | 可能原因 | 定位手段 | 解决方案 |
| --- | --- | --- | --- |
| `Cannot map checkpoint/savepoint state for operator ...` | 算子 UID 变化或拓扑变更 | Exceptions、对比新旧拓扑 | 保持 UID 与拓扑；确认移除算子时加 `--allowNonRestoredState` |
| `Savepoint ... does not exist` | 路径错误、Savepoint 未生成完整 | 检查 `docker/savepoints/` 下 `_metadata` | 使用正确的 `savepoint-xxxx` 路径；重新触发 Savepoint |
| `InvalidTypesException` / `Type is not a valid POJO type` | 类型不符合 POJO 规则、泛型擦除 | 异常栈指向的算子 | 使用 public 类、无参构造、public 字段或 getter/setter；lambda 加 `.returns(Types...)` |
| `NotSerializableException` | 算子 / 函数捕获了不可序列化对象（如 Logger、连接） | 异常栈中的字段名 | 改为 `transient` 并在 `open()` 初始化；避免在匿名类中捕获外部对象 |
| JSON 解析异常 / 脏数据导致重启 | 上游数据格式非法、字段类型不匹配 | TM 日志第一条异常、Kafka 消息抽样 | 清洗数据、开启容错配置（如 `json.ignore-parse-errors`，谨慎使用）、死信队列 |
| 作业提交报 `ClassNotFoundException` | 未 `mvn package`、Jar 路径错、缺少 `-c` 主类 | 提交命令与 Jar 内容 | 重新打包并核对 `/opt/flink/java-labs/target/flink-labs-1.0.0.jar` 与主类名 |
| `exec:java` 报类加载异常 | 线程上下文类加载器与 Flink 不一致 | 运行命令 | 改用 `mvn -q compile exec:exec -Dexec.mainClass=...` |
| SQL 报 `Could not find any factory for identifier 'xxx'` | 连接器 Jar 不在 `/opt/flink/lib`、版本不匹配、权限不可读 | `docker compose exec jobmanager ls -l /opt/flink/lib` | 在镜像中加入对应连接器（如 `flink-sql-connector-kafka-5.1.0-2.3.jar`）并重建镜像 |

#### Kafka Exactly-Once 与网络

| 现象 | 可能原因 | 定位手段 | 解决方案 |
| --- | --- | --- | --- |
| `InvalidTxnTimeoutException` / 事务超时 | Sink `transaction.timeout.ms` 大于 Broker `transaction.max.timeout.ms`（Kafka 默认 900000） | 异常栈、Broker 配置 | Sink 设置 `transaction.timeout.ms` ≤ 900000（第 10 章示例已对齐）或调大 Broker 上限 |
| `ProducerFencedException` / 事务频繁中止 | transactional id 冲突、Checkpoint 间隔过长或频繁失败、作业异常重启 | Sink 日志、Checkpoint 历史 | 每个作业使用唯一 `transactional-id-prefix`；保证 Checkpoint 稳定且间隔远小于事务超时 |
| 容器内作业连 `localhost:9092` 失败 | 容器内 `localhost` 指向自身，不是 Kafka | TM 日志连接拒绝 / 超时 | 容器内改用 `kafka:29092`；宿主机工具才用 `localhost:9092` |
| `Connection to node ... could not be established` | Broker 地址、监听器、网络策略或认证配置错误 | Kafka 客户端日志、Broker 日志 | 核对 `bootstrap.servers`、listener advertised 地址、防火墙与 SASL/SSL 配置（第 15 章） |
| 8081 打不开或连接被拒绝 | 容器未就绪、端口占用、REST 绑定地址错误 | `docker compose ps`、`docker compose logs jobmanager` | 等待启动；修改端口映射；检查 `rest.bind-address` |

#### 时间、Watermark 与数据倾斜

| 现象 | 可能原因 | 定位手段 | 解决方案 |
| --- | --- | --- | --- |
| 窗口一直不输出 | Watermark 不推进、未声明事件时间、存在空闲分区 | Watermarks 页面、算子 `currentInputWatermark` | 定义 Watermark；配置 `table.exec.source.idle-timeout` 或 `withIdleness`；检查时间戳 |
| 迟到数据被丢弃 | Watermark 推进过快、乱序超出边界 | 数据时间戳分布、Watermark | 增大 Watermark 延迟（如 `bounded-out-of-orderness`）；配置 allowed lateness / 侧输出 |
| 聚合结果明显偏慢且个别 key 延迟 / 吞吐上不去 | 数据倾斜；并行度、分区数或外部系统瓶颈 | Subtask 指标、key 分布、busy、lag、下游耗时 | 两阶段聚合（加盐）、MiniBatch（第 12 章）；提升并行度与分区数、批量写入、异步 IO、缓存维表 |

## 动手实验

> 以下故障均可在本地 Docker 环境复现，用于练习“看现象 → 找证据 → 定位根因 → 修复”的闭环。实验前先启动环境并打包 Java 工程：

```bash
cd java-labs
mvn -q clean package -DskipTests

cd ../docker
docker compose up -d --build
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:29092 --create --if-not-exists \
  --topic user-events --partitions 3 --replication-factor 1
```

### 故障 1：SQL 连接器找不到（依赖缺失）

**目的**：区分“SQL 语法错误”与“连接器 Jar 缺失”。

```bash
docker compose exec jobmanager ./bin/sql-client.sh
```

依次输入：

```sql
SET 'execution.runtime-mode' = 'batch';
CREATE TABLE jdbc_sink (id BIGINT, name STRING) WITH (
    'connector' = 'jdbc',
    'url' = 'jdbc:mysql://localhost:3306/demo',
    'table-name' = 'demo'
);
```

**预期现象**：SQL Client 报 `Could not find any factory for identifier 'jdbc'` 一类的校验异常，作业无法提交。

**定位过程**：执行 `docker compose exec jobmanager ls -l /opt/flink/lib | grep -i -E 'kafka|jdbc|prometheus'`，可以看到自定义镜像只补充了 Kafka 连接器与 Prometheus Reporter，没有 JDBC 连接器。

**解决方案**：使用已包含的连接器；或在 `docker/Dockerfile` 中加入对应版本的 JDBC 连接器 Jar 后执行 `docker compose up -d --build --force-recreate` 重建镜像。

### 故障 2：Checkpoint 目录不可写导致失败与重启循环

**目的**：识别“Checkpoint 失败 → 作业失败 / 重启”的链路，区分存储权限问题与作业代码问题。

```bash
# 使用不存在的目录作为 Checkpoint 目录（容器内以 flink 用户运行，无法在根目录创建）
docker compose exec jobmanager ./bin/flink run \
  -c com.flinkdocs.ch08.CheckpointDemoJob \
  /opt/flink/java-labs/target/flink-labs-1.0.0.jar \
  kafka:29092 file:///nonexistent/checkpoints
```

**预期现象**：作业先进入 `RUNNING`，约 5 秒后首次 Checkpoint 触发失败；Web UI 的 Checkpoints 页面出现失败记录，Exceptions 中有与目录创建 / 权限相关的异常；按第 08 章脚本配置的 `fixed-delay` 策略（3 次、间隔 5 秒）重启，最终进入 `FAILED`；JobManager 日志可见 `Failed to trigger checkpoint` 等关键字。

**定位命令**：`docker compose exec jobmanager ./bin/flink list -a` 与 `docker compose logs --tail=100 jobmanager | grep -i -E 'checkpoint|AccessDenied|Exception'`。

**解决方案**：把最后一个参数改为已挂载且可写的 `file:///opt/flink/checkpoints` 重新提交，然后到 Web UI 确认 Checkpoint 周期性成功。

### 故障 3：容器内误用 `localhost:9092` 导致连接失败与频繁重启

**目的**：掌握容器网络地址差异与 Kafka 客户端超时参数对排障节奏的影响。

进入交互式 SQL Client（`docker compose exec jobmanager ./bin/sql-client.sh`），粘贴以下 SQL（故意使用 `localhost:9092`，并缩短客户端超时便于快速观察）：

```sql
SET 'execution.runtime-mode' = 'streaming';
SET 'execution.checkpointing.interval' = '5s';
SET 'restart-strategy.type' = 'fixed-delay';
SET 'restart-strategy.fixed-delay.attempts' = '3';
SET 'restart-strategy.fixed-delay.delay' = '5s';

CREATE TABLE kafka_wrong_address (
    order_id BIGINT, user_id STRING, amount DECIMAL(10, 2), status STRING
) WITH (
    'connector' = 'kafka',
    'topic' = 'orders-input',
    'properties.bootstrap.servers' = 'localhost:9092',
    'properties.default.api.timeout.ms' = '5000',
    'properties.request.timeout.ms' = '3000',
    'properties.group.id' = 'flink-wrong-address-demo',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'json'
);
CREATE TABLE total_print (
    user_id STRING, order_cnt BIGINT, total_amount DECIMAL(10, 2)
) WITH ('connector' = 'print');

INSERT INTO total_print
SELECT user_id, COUNT(*) AS order_cnt, SUM(amount) AS total_amount
FROM kafka_wrong_address WHERE status = 'PAID' GROUP BY user_id;
```

**预期现象**：作业启动后因 Kafka 元数据请求超时而失败，按重启策略重试 3 次后进入 `FAILED`；Web UI Exceptions 中可见连接 `localhost:9092` 超时 / 连接拒绝相关异常。

**定位与修复**：容器内访问 Kafka 使用服务名与内部端口 `kafka:29092`（`localhost:9092` 只给宿主机工具使用）；修改 `properties.bootstrap.servers` 后重新提交，作业应正常进入 `RUNNING`。

### 故障 4（选做）：从错误的 Savepoint 路径或拓扑恢复

**目的**：识别状态恢复失败的两种典型原因。

```bash
JAR=/opt/flink/java-labs/target/flink-labs-1.0.0.jar
# 1) 路径错误：直接恢复一个不存在的 Savepoint（预期：提交或启动失败，JM 日志提示无法恢复）
docker compose exec jobmanager ./bin/flink run -s file:///opt/flink/savepoints/savepoint-does-not-exist \
  -c com.flinkdocs.ch08.CheckpointDemoJob $JAR kafka:29092 file:///opt/flink/checkpoints
# 2) 先运行作业并生成 Savepoint
docker compose exec jobmanager ./bin/flink run -d -c com.flinkdocs.ch08.CheckpointDemoJob $JAR kafka:29092 file:///opt/flink/checkpoints
docker compose exec jobmanager ./bin/flink list -r
docker compose exec jobmanager ./bin/flink stop --savepointPath file:///opt/flink/savepoints <job-id>
# 3) 拓扑不兼容：把有状态作业的 Savepoint 恢复到拓扑完全不同的 WordCountJob
docker compose exec jobmanager ./bin/flink run -s file:///opt/flink/savepoints/savepoint-xxxx \
  -c com.flinkdocs.ch03.WordCountJob $JAR
```

预期：恢复失败，异常提示 Savepoint 状态无法映射到新程序中的算子。可对比新旧拓扑与算子 UID，理解为什么有状态算子必须显式 `uid()`；确认要放弃未映射状态时才加 `--allowNonRestoredState`。

## 最佳实践 / 进阶技巧

| 主题 | 建议 |
| --- | --- |
| 可观测性先行 | 上线前配好 Checkpoint 失败、重启次数、反压、延迟、Kafka lag 告警（第 13 章） |
| 保留现场与变更管理 | 先保存异常栈、JM/TM 日志、Checkpoint 历史、指标与变更记录再重启或回滚；配置、镜像、SQL 变更走版本控制与审批 |
| 最小复现 | 在本地 Docker 环境用最小作业复现问题，排除生产环境干扰 |
| 重启策略 | 生产使用 `fixed-delay` 或 `exponential-delay` 并设置上限，避免无限重启放大故障 |
| 幂等、容错与死信 | 外部写入尽量幂等；对脏数据使用侧输出 / 死信队列，谨慎使用忽略解析错误的开关 |
| 容量与压测 | 上线前按峰值流量压测，预留 30% 以上余量，关注状态增长趋势 |
| Runbook | 把高频故障的现象、定位命令与修复步骤沉淀为团队 Runbook，定期演练 |

## 常见坑与排查

| 现象 / 误区 | 说明与纠正 |
| --- | --- |
| 只看最后一行异常 / 把重启次数当根因 | 根因通常在第一个 `Caused by`；频繁重启是结果，必须找到每次失败的原始异常 |
| 反压只看最上游 | 应从下游往上游找“busy 高但反压低”的算子，才是真正瓶颈 |
| Checkpoint 一失败就调大超时 | 先看是对齐慢、状态大还是存储问题，盲目调大超时可能掩盖根因 |
| 看到延迟就加并行度 | 先确认是反压、倾斜、Kafka lag 还是外部系统限流；并行度不是万能药 |
| 用 `localhost:9092` 提交容器内作业 | 容器内 `localhost` 是容器自身，Flink 作业应使用 `kafka:29092` |
| 忽略容器内存 limit | JVM 参数与进程内存配置再大，超过容器 limit 仍会被 OOMKill |
| 直接 `cancel` 而不 `stop` / 改 SQL 后直接恢复 | `cancel` 不生成 Savepoint，保留状态升级用 `flink stop --savepointPath`；拓扑或算子变化会导致状态映射失败 |
| 忽略时间戳与时区 | 事件时间窗口异常优先检查数据时间戳单位与 `table.local-time-zone` |
| 生产环境凭猜测改配置 | 每次只改一个变量并观察指标，保留可回滚配置 |

## 本章小结

- 排障闭环：**止损 → 收集证据 → 假设 → 验证 → 修复 → 复盘**；先看作业状态与第一个 `Caused by`。
- 工具箱：Web UI（Exceptions / Checkpoints / Back Pressure / Watermarks）、REST API、JM / TM 日志、Prometheus 指标、容器状态。
- 反压由下游变慢通过 credit-based 流控向上游传播；找 busy 高且反压低的算子。Checkpoint 失败常见于对齐慢、状态大、外部存储与资源不足；持续失败会触发作业失败与重启。
- OOM 要区分堆内、堆外、Metaspace、Native 与容器 limit；容器被杀用 `OOMKilled` 与退出码 137 确认。
- 状态恢复失败优先检查 Savepoint 路径、算子 UID、拓扑变化、并行度与状态类型；有状态算子必须显式 `uid()`。
- 容器内 Kafka 地址是 `kafka:29092`，宿主机是 `localhost:9092`；Exactly-Once 事务超时需对齐 Broker 的 `transaction.max.timeout.ms`。
- Watermark 不推进、时区与数据倾斜是“结果不对 / 延迟”的常见根因，优先用 Watermarks 页面与 Subtask 指标定位。

## 自测题

1. **选择题**：作业持续处于 `RUNNING → RESTARTING` 循环，最先应该查看哪里？
   A. 只统计重启次数
   B. Web UI 的 Exceptions 页面与 TaskManager 日志中的第一个 `Caused by`
   C. 直接调大 TaskManager 内存
   D. 重启 Docker
2. **选择题**：某个作业 Checkpoint 耗时持续变长并超时，Checkpoint 大小也在增长，最可能的原因是？
   A. Kafka 分区太少
   B. 状态持续膨胀（缺少 TTL / 窗口或 Join 状态未回收）导致快照变慢
   C. 作业并行度太高
   D. REST 端口冲突
3. **简答题**：如何根据 `busyTimeMsPerSecond` 与 `backPressuredTimeMsPerSecond` 判断反压瓶颈算子？
4. **简答题**：容器内提交的 Flink 作业连接 Kafka 报连接超时，而宿主机上的控制台消费者正常，最可能的原因是什么？如何修复？
5. **操作题**：写出在本地 Docker 环境复现“Checkpoint 目录不可写导致作业失败”的命令，并给出修复后的提交命令。
6. **简答题**：从 Savepoint 恢复时报 `Cannot map checkpoint/savepoint state for operator ...`，列出至少三个可能原因与处理方式。

<details>
<summary>参考答案</summary>

1. **B**。重启是结果，根因在每次失败的异常栈中；应先看 Exceptions 与 TM 日志里的第一个 `Caused by`。
2. **B**。Checkpoint 大小持续增长说明状态膨胀，快照数据量与耗时随之上升；应检查状态 TTL、窗口 / Join 清理，并考虑增量 Checkpoint 或 RocksDB / ForSt。
3. 沿数据流从下游往上游排查：若某算子 `busyTimeMsPerSecond` 高而 `backPressuredTimeMsPerSecond` 低，说明它是瓶颈（下游慢导致上游被反压）；若所有算子 busy 都高，考虑并行度或资源不足；若只有个别 Subtask busy 高，优先怀疑数据倾斜。
4. 容器内 `localhost` 指向容器自身，不是 Kafka 容器；宿主机工具用 `localhost:9092` 映射正常，而 Flink 作业在容器内应使用 Docker 网络服务名与内部端口 `kafka:29092`。修改 SQL 的 `properties.bootstrap.servers` 或 Java 参数为 `kafka:29092` 后重新提交。
5. 复现：`docker compose exec jobmanager ./bin/flink run -c com.flinkdocs.ch08.CheckpointDemoJob /opt/flink/java-labs/target/flink-labs-1.0.0.jar kafka:29092 file:///nonexistent/checkpoints`；修复：将最后一个参数改为已挂载且可写的 `file:///opt/flink/checkpoints`。
6. ① 算子未显式设置 `uid()` 或拓扑变更导致 UID 变化 → 保持拓扑并显式 `uid()`；② 删除了旧算子导致状态无归属 → 确认后使用 `--allowNonRestoredState`（SQL：`execution.savepoint.ignore-unclaimed-state`）并评估丢状态影响；③ 并行度超过最大并行度或状态后端 / 状态类型不兼容 → 调整并行度、保持状态类型兼容或新建作业迁移；④ Savepoint 来自不同版本或路径文件损坏 → 核对 `_metadata` 与版本兼容性。

</details>

## 官方参考

- Flink 2.3 文档 · Checkpointing：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/ops/checkpointing/>
- Flink 2.3 文档 · 重启策略：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/ops/restart_strategies/>
- Flink 2.3 文档 · 指标：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/ops/metrics/>
- Flink 2.3 文档 · 状态后端：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/ops/state/state_backends/>
- Flink 2.3 文档 · 生产就绪检查清单：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/ops/production_ready/>
- Flink 2.3 文档 · 配置：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/deployment/config/>
