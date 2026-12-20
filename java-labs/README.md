# Java 实验工程（java-labs）

本工程是《Apache Flink 从 0 基础到专家》的 Java 代码实验集，基于 **Flink 2.3.1 + Java 17 + Maven**。
每个章节的 Java 示例都放在 `src/main/java/com/flinkdocs/chXX/`，对应单元测试放在 `src/test/java/com/flinkdocs/chXX/`。

## 1. 环境要求

- JDK 17（Flink 2.x 默认运行时）
- Maven 3.9+
- 可选：Docker（没有本地 JDK/Maven 时，用容器编译与运行，见下文）

## 2. 快速命令

```bash
cd java-labs

# 编译
mvn -q compile

# 运行全部单元测试（本地 MiniCluster，无需 Docker）
mvn -q test

# 打包为薄 Jar（只包含 com.flinkdocs 类，供提交到 Flink 集群）
mvn -q clean package -DskipTests

# 本地运行任意主类（独立 JVM，无需 Docker）
mvn -q compile exec:exec -Dexec.mainClass=com.flinkdocs.ch03.WordCountJob

# 提交到 docker/docker-compose.yml 启动的 Flink 集群
cd ../docker
docker compose exec jobmanager ./bin/flink run -c com.flinkdocs.ch03.WordCountJob \
  /opt/flink/java-labs/target/flink-labs-1.0.0.jar
```

> **为什么用 `exec:exec` 而不是 `exec:java`？**
> Flink 的 Table API 在反序列化执行计划时会通过线程上下文类加载器加载类；`exec:java` 直接运行在 Maven JVM 中，容易出现 `ClassNotFoundException`。`exec:exec` 会启动独立 JVM，行为与生产提交一致。

### 没有本地 JDK/Maven：用 Maven 容器

```bash
# 在 java-labs 目录执行（Windows PowerShell）
docker run --rm -v "${PWD}:/workspace" -w /workspace maven:3.9-eclipse-temurin-17 mvn -q test
docker run --rm -v "${PWD}:/workspace" -w /workspace maven:3.9-eclipse-temurin-17 mvn -q clean package -DskipTests
docker run --rm -v "${PWD}:/workspace" -w /workspace maven:3.9-eclipse-temurin-17 \
  mvn -q compile exec:exec -Dexec.mainClass=com.flinkdocs.ch03.WordCountJob
```

## 3. 实验清单

| 章节 | 主类 | 说明 | 本地运行 |
| --- | --- | --- | --- |
| 03 | `ch03.WordCountJob` | 第一个 DataStream 作业：实时词频统计 | 是 |
| 04 | `ch04.DataStreamApiDemoJob` | filter / map / flatMap / keyBy / reduce | 是 |
| 04 | `ch04.SideOutputJob` | ProcessFunction + Side Output 分流 | 是 |
| 04 | `ch04.FileSinkJob` | Sink V2：FileSink 写入文件系统 | 需参数或 Docker |
| 05 | `ch05.TableApiBasicJob` | Java 中执行 Flink SQL（批模式） | 是 |
| 06 | `ch06.EventTimeWindowJob` | 事件时间 Watermark + 滚动窗口增量聚合 | 是 |
| 06 | `ch06.ProcessFunctionTimerJob` | KeyedProcessFunction 事件时间定时器 | 是 |
| 07 | `ch07.KeyedStateJob` | ValueState + ListState 用户累计统计 | 是 |
| 07 | `ch07.StateTtlJob` | State TTL 实现 10 秒幂等去重 | 是 |
| 07 | `ch07.BroadcastStateJob` | Broadcast State 动态规则告警 | 是 |
| 08 | `ch08.CheckpointDemoJob` | Checkpoint / 状态后端 / 重启策略配置 + Kafka 有状态作业 | 需 Kafka |
| 09 | `ch09.TableApiJoinJob` | Table API fromValues + SQL Join | 是 |
| 09 | `ch09.UdfJob` | ScalarFunction 与 TableFunction | 是 |
| 10 | `ch10.KafkaPipelineJob` | KafkaSource → 转换 → KafkaSink（Exactly-Once） | 需 Kafka |
| 10 | `ch10.NumberSequenceSourceJob` | 新 Source API（NumberSequenceSource） | 是 |
| 10 | `ch10.CustomSinkJob` | 自定义 Sink V2 实现 | 是 |
| 11 | `ch11.CepFraudJob` | CEP 连续 3 笔大额交易风控 | 是 |
| 12 | `ch12.SkewedAggregationJob` | 两阶段加盐聚合治理数据倾斜 | 是 |
| 13 | `ch13.MetricsJob` | Counter / Gauge 自定义指标（需 Kafka + 监控栈） | 需 Kafka |

## 4. 单元测试

测试使用 JUnit 5 + Flink 本地 MiniCluster（`StreamExecutionEnvironment.createLocalEnvironment(1)`），
通过测试专用的 `CollectingSink`（Sink V2 实现）把输出收集到内存列表后断言，无需启动 Docker 集群。

```bash
mvn -q test
# 单个测试类
mvn -q test -Dtest=WordCountJobTest
```

已覆盖的测试：

- `ch03.WordCountJobTest`
- `ch04.DataStreamApiDemoJobTest`、`ch04.SideOutputJobTest`
- `ch06.EventTimeWindowJobTest`、`ch06.ProcessFunctionTimerJobTest`
- `ch07.KeyedStateJobTest`、`ch07.StateTtlJobTest`
- `ch08.CheckpointDemoJobTest`
- `ch09.UdfJobTest`
- `ch11.CepFraudJobTest`
- `ch12.SkewedAggregationJobTest`

## 5. 运行需要 Kafka 的实验

先在 `docker/` 目录启动环境并创建主题：

```bash
cd ../docker
docker compose up -d

# 创建 user-events 主题（ch08 CheckpointDemoJob / ch13 MetricsJob 使用）
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:29092 \
  --create --if-not-exists --topic user-events --partitions 3 --replication-factor 1

# 创建 orders-input / orders-output 主题（ch10 KafkaPipelineJob 使用）
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:29092 \
  --create --if-not-exists --topic orders-input --partitions 3 --replication-factor 1
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:29092 \
  --create --if-not-exists --topic orders-output --partitions 3 --replication-factor 1

# 生产测试消息（格式：user,amount）
"alice,100" | docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:29092 --topic user-events
```

提交 Kafka 相关作业（容器内地址为 `kafka:29092`）：

```bash
# ch08：有状态累计作业（带 Checkpoint 配置）
docker compose exec jobmanager ./bin/flink run -c com.flinkdocs.ch08.CheckpointDemoJob \
  /opt/flink/java-labs/target/flink-labs-1.0.0.jar kafka:29092 file:///opt/flink/checkpoints

# ch10：Kafka → 大写转换 → Kafka（Exactly-Once）
docker compose exec jobmanager ./bin/flink run -c com.flinkdocs.ch10.KafkaPipelineJob \
  /opt/flink/java-labs/target/flink-labs-1.0.0.jar kafka:29092 orders-input orders-output

# ch13：自定义指标（需先启动监控栈）
docker compose --profile monitoring up -d
docker compose exec jobmanager ./bin/flink run -c com.flinkdocs.ch13.MetricsJob \
  /opt/flink/java-labs/target/flink-labs-1.0.0.jar kafka:29092
```

> **Exactly-Once 注意**：`KafkaPipelineJob` 使用两阶段提交，必须开启 Checkpoint；Kafka Broker 默认
> `transaction.max.timeout.ms=900000`，代码中已通过 `.setProperty("transaction.timeout.ms", "900000")` 对齐。

## 6. Flink 2.x API 要点（与 1.x 的差异）

本工程的所有代码均按 Flink 2.3.1 编写，注意以下 2.x 变化：

| 主题 | Flink 1.x 常见写法 | Flink 2.x 写法（本工程） |
| --- | --- | --- |
| 内存数据源 | `env.fromElements(...)` | `env.fromData(...)`（`fromElements` 仍可用但推荐 `fromData`） |
| 旧 Source/Sink | `addSource(SourceFunction)` / `addSink(SinkFunction)` | `fromSource(Source, WatermarkStrategy, name)` / `sinkTo(Sink)` |
| 状态后端 | `env.setStateBackend(new ...)` | `Configuration` + `StateBackendOptions.STATE_BACKEND`（`hashmap` / `rocksdb` / `forst`） |
| 重启策略 | `env.setRestartStrategy(RestartStrategies...)` | `Configuration` + `RestartStrategyOptions.RESTART_STRATEGY` |
| Checkpoint 存储 | `env.getCheckpointConfig().setCheckpointStorage(...)` | `Configuration` + `CheckpointingOptions.CHECKPOINTS_DIRECTORY` |
| 外部化 Checkpoint | `enableExternalizedCheckpoints(...)` | `CheckpointingOptions.EXTERNALIZED_CHECKPOINT_RETENTION` |
| 函数 `open` | `open(Configuration)` | `open(OpenContext)`（`org.apache.flink.api.common.functions.OpenContext`） |
| Table 依赖 | `flink-table-planner-blink` | `flink-table-planner_2.12` + `flink-table-runtime` |
| Kafka 连接器 | `flink-connector-kafka:3.x-1.20` | `flink-connector-kafka:5.1.0-2.3` |

## 7. 常见问题

| 现象 | 原因与解决 |
| --- | --- |
| `ClassNotFoundException: ...SimpleUdfStreamOperatorFactory` | 使用了 `mvn exec:java`，改用 `mvn -q compile exec:exec -Dexec.mainClass=...` |
| 首次构建很慢 | 首次会下载 Flink 依赖（约 200 MB），耐心等待或配置 Maven 镜像 |
| 提交集群报 `ClassNotFoundException: com.flinkdocs...` | 未先执行 `mvn package`，或 Jar 路径写错；确认 `/opt/flink/java-labs/target/flink-labs-1.0.0.jar` 存在 |
| Kafka 作业连接 `localhost:9092` 失败 | 在容器内运行的 Flink 作业应使用 `kafka:29092`，`localhost:9092` 仅供宿主机工具使用 |
| Kafka Sink 报事务超时 | 调整 `transaction.timeout.ms` 不超过 Broker 的 `transaction.max.timeout.ms`（默认 900000） |
| 端口 8081 被占用 | 修改 `docker/docker-compose.yml` 的端口映射 |
