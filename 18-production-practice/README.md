# 第 18 章 生产实战案例

> 所属阶段：阶段四 · 专家进阶 ｜ 难度：⭐⭐⭐⭐⭐ ｜ 前置章节：[第 06 章 时间与窗口](../06-time-watermark/README.md)、[第 07 章 状态管理](../07-state/README.md)、[第 08 章 Checkpoint](../08-checkpoint/README.md)、[第 10 章 连接器](../10-connectors/README.md)、[第 12 章 性能调优](../12-performance/README.md)、[第 13 章 监控](../13-observability/README.md)、[第 14 章 部署](../14-deployment/README.md)

## 学习目标

学完本章，你将能够：

- 解释实时数仓 ODS / DWD / DWS / ADS 四层的职责、数据流与存储选型，说清 Lambda、Kappa 与流批一体的区别
- 独立完成综合项目“电商实时订单分析平台”：从 Kafka 接收订单，经 Flink SQL 分层计算，输出品类实时 GMV
- 用 DataStream API 思路复用第 06 / 07 / 08 / 10 / 12 / 13 章的组件实现同一套逻辑
- 为实时作业设计监控指标、告警规则、Savepoint 运维流程与数据质量校验
- 说明实时风控（CEP）与 CDC 入湖（Flink CDC → Kafka → Flink SQL → Paimon / Iceberg）的架构要点
- 掌握容量评估方法，并能对照上线检查清单评审一个 Flink 作业

## 本章导读

前面各章分别讲了时间、窗口、状态、Checkpoint、连接器、调优与监控；本章把它们串成完整的生产链路。生产实战的核心不是“会写一个算子”，而是回答四个问题：**数据怎么分层、链路怎么保证正确、作业怎么稳定运行、容量怎么估算**。

```mermaid
flowchart LR
    subgraph SRC["数据源"]
        App["业务系统 / App"]
        DB["MySQL / 埋点日志"]
    end
    subgraph KAFKA["Kafka（ODS 缓冲）"]
        T1["ods_orders<br/>原始订单 JSON"]
        T2["ods_binlog<br/>CDC 变更"]
    end
    subgraph FLINK["Flink 作业（流批一体）"]
        DWD["DWD 明细<br/>清洗 / 过滤 / 去重"]
        DWS["DWS 汇总<br/>窗口聚合 / 指标"]
        ADS["ADS 应用<br/>大屏 / 风控 / 报表"]
    end
    subgraph STORE["存储与应用"]
        OLAP["OLAP / Redis<br/>实时大屏"]
        LAKE["Paimon / Iceberg<br/>湖仓"]
    end
    App --> T1 --> DWD --> DWS --> ADS
    DB --> T2 --> DWD
    ADS --> OLAP
    ADS --> LAKE
    DWD --> LAKE
```

## 一、实时数仓分层方法论

### 1. 四层职责

| 分层 | 全称 | 职责 | 数据特征 | 典型存储 | 示例 |
| --- | --- | --- | --- | --- | --- |
| ODS | Operational Data Store | 贴源采集，保留原始格式，几乎不加工 | 原始、可能含脏数据、可重放 | Kafka、对象存储、湖仓原始表 | `ods_orders`（原始订单 JSON） |
| DWD | Data Warehouse Detail | 清洗、过滤、去重、标准化、脱敏、维度退化 | 一行一条业务明细，口径统一 | 湖仓表（Paimon / Iceberg / Hive） | `dwd_orders`（已支付有效订单） |
| DWS | Data Warehouse Summary | 按主题与粒度轻度汇总，沉淀指标 | 宽表或聚合指标，可更新 | 湖仓表、OLAP | 每 10 秒各品类 GMV 与订单数 |
| ADS | Application Data Store | 面向具体应用组织结果数据 | 结果表，按应用需求裁剪 | OLAP（Doris / ClickHouse / StarRocks）、Redis、Kafka | `ads_category_gmv`（实时大屏） |

分层带来的收益：**口径统一**（DWD 只清洗一次）、**复用**（多个 ADS 共享 DWS 指标）、**可回溯**（ODS 可重放、湖仓快照可回刷）、**隔离变化**（上游 schema 变更影响可控）。

选型经验：

- **ODS 用 Kafka**：削峰、解耦、可重放，保留期按回溯需求设置（如 3~7 天）。
- **DWD / DWS 用湖仓表（Paimon / Iceberg）**：支持流式写入、主键更新、快照查询与 Schema Evolution，适合作为实时数仓的长期存储。
- **ADS 按访问模式选**：高并发点查用 Redis / HBase；多维分析与大屏用 OLAP；下游订阅用 Kafka。
- **维表**：变化不频繁、需要点查的放 Redis / JDBC；需要按事件时间回溯历史版本的用版本表（Temporal Join）。

### 2. Lambda、Kappa 与流批一体

| 架构 | 核心思想 | 优点 | 缺点 | 适用场景 |
| --- | --- | --- | --- | --- |
| Lambda | 批处理层保证最终准确，流处理层保证低延迟，两套链路合并服务 | 实时性与准确性兼顾，批链路可修正流链路误差 | 两套代码与两套口径，维护成本高 | 已有成熟批链路、对流延迟要求高的传统数仓 |
| Kappa | 只保留流链路，历史数据通过消息重放重算 | 一套代码、一套口径、架构简单 | 依赖消息保留期与重放能力，超长历史重算成本高 | 实时数仓、事件驱动型业务 |
| 流批一体 | 同一套 API / SQL 与同一套存储，批模式与流模式语义统一 | 开发与运维成本最低，口径天然一致 | 对流批两端的存储与引擎能力要求高 | Flink + Paimon / Iceberg 的新一代实时数仓 |

Flink 的流批一体体现在：DataStream API 与 Table / SQL 同一套编程模型，`execution.runtime-mode` 可切换 `streaming` / `batch`；Paimon 等湖仓格式同时支持流式写入与批式读取，使 DWD / DWS 层不必维护两条链路。

## 二、综合实战项目：电商实时订单分析平台

### 1. 需求

- 订单服务把订单事件以 JSON 写入 Kafka 主题 `ods_orders`（3 分区）。
- 实时过滤无效订单（未支付、金额非正、用户为空），形成 DWD 明细。
- 每 10 秒滚动窗口按品类统计订单数与 GMV，写入 ADS 结果表；实验环境输出到 `print`，生产可替换为 Kafka、OLAP 或数据湖。
- 作业开启 Checkpoint（Exactly-Once），支持 Savepoint 停机升级与扩缩容。
- 具备监控指标、告警规则与数据质量校验手段。

### 2. 架构

```mermaid
flowchart LR
    P["订单服务 / 模拟生产者"] -->|"JSON 消息"| K1["Kafka topic: ods_orders<br/>3 分区"]
    K1 --> ODS["ODS 层<br/>ods_orders 源表<br/>Watermark = event_time - 5s"]
    ODS --> DWD["DWD 层<br/>dwd_orders 视图<br/>status = PAID 且 amount > 0"]
    DWD --> DWS["DWS 层<br/>10 秒滚动窗口<br/>按 category 聚合 COUNT / SUM"]
    DWS --> ADS["ADS 层<br/>ads_category_gmv<br/>window_start / window_end / order_cnt / gmv"]
    ADS --> OUT["print（实验）<br/>可替换为 Kafka / OLAP / 数据湖"]
    subgraph OPS["运维保障"]
        CP["Checkpoint 5s<br/>EXACTLY_ONCE"]
        SP["Savepoint<br/>升级 / 扩缩容"]
        MON["Prometheus + Grafana<br/>吞吐 / 繁忙度 / Checkpoint"]
    end
    OPS -.-> DWS
```

### 3. 数据模型

订单消息字段（对应 `ods_orders` 表结构）：

| 字段 | 类型 | 说明 | 质量约束 |
| --- | --- | --- | --- |
| `order_id` | `BIGINT` | 订单唯一 ID | 非空、幂等去重键 |
| `user_id` | `STRING` | 下单用户 ID | 非空 |
| `category` | `STRING` | 商品品类 | 非空，作为 DWS 聚合 key |
| `amount` | `DECIMAL(10, 2)` | 订单金额 | 大于 0 |
| `status` | `STRING` | 订单状态，如 `PAID` / `CREATED` / `CANCELLED` | DWD 只保留 `PAID` |
| `order_time` | `STRING` | 下单时间字符串，如 `2026-12-19 10:00:01` | 经计算列转为事件时间 `event_time` |
| `event_time` | `TIMESTAMP(3)` | 计算列：`TO_TIMESTAMP(order_time, 'yyyy-MM-dd HH:mm:ss')` | 用于 Watermark 与窗口划分 |

ADS 结果表 `ads_category_gmv`：`window_start`、`window_end`、`category`、`order_cnt`、`gmv`。

### 4. Kafka 主题与消息格式

Kafka 主题 `ods_orders` 为 3 分区，生产者是订单服务或模拟脚本，Flink 作业以 group id `flink-labs-ecommerce-ods` 消费，消息为 UTF-8 编码的单行 JSON。消息示例：

```json
{"order_id":1,"user_id":"u1","category":"phone","amount":6999.00,"status":"PAID","order_time":"2026-12-19 10:00:01"}
```

### 5. 运行步骤（Flink SQL）

实验脚本：[sql-labs/18-production-practice/01-ecommerce-realtime.sql](../sql-labs/18-production-practice/01-ecommerce-realtime.sql)

```bash
cd docker
docker compose up -d --build

# 1. 创建 ODS 主题
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:29092 --create --if-not-exists \
  --topic ods_orders --partitions 3 --replication-factor 1

# 2. 提交 SQL 作业（流式长运行作业）
docker compose exec -T jobmanager ./bin/sql-client.sh \
  -f /opt/sql-labs/18-production-practice/01-ecommerce-realtime.sql

# 3. 另开终端，在宿主机生产测试消息（PowerShell 用单引号包裹整行 JSON）
echo '{"order_id":1,"user_id":"u1","category":"phone","amount":6999.00,"status":"PAID","order_time":"2026-12-19 10:00:01"}' | \
  docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:29092 --topic ods_orders

# 4. 观察窗口结果
docker compose logs -f taskmanager | grep -E 'ads_category_gmv|\+I\['
```

> **观察窗口触发**：脚本中 Watermark 为 `event_time - 5 秒`，10 秒窗口 `[10:00:00, 10:00:10)` 需要 Watermark 达到 `10:00:10` 才触发。因此发送 `order_time = 2026-12-19 10:00:01` 的消息后，还需继续发送时间更晚的消息（例如 `10:00:20`、`10:00:35`），窗口才会输出。脚本已设置 `table.exec.source.idle-timeout = '5 s'`，用于处理 Kafka 多分区中部分分区无数据拖住 Watermark 的问题。
>
> `-f` 模式提交流作业后会打印 Job ID 并退出客户端，作业继续在集群运行；用 `./bin/flink list -r` 查看运行中的作业，用 `./bin/flink cancel <job-id>` 取消。
>
> **关于时间字段解析**：Flink JSON Format 对 `TIMESTAMP` 字段的解析格式较严格，直接写 `TIMESTAMP(3)` 时消息中的时间字符串容易解析失败并被置为 `NULL`（表现为作业正常运行但窗口无输出）。本脚本把 `order_time` 声明为 `STRING`，再用计算列 `event_time AS TO_TIMESTAMP(order_time, 'yyyy-MM-dd HH:mm:ss')` 显式转换，是更稳妥的工程写法。

### 6. SQL 逐层讲解

脚本开头通过 `SET` 开启流模式、5 秒 Checkpoint 与 `EXACTLY_ONCE`；`SET` 只对当前 SQL Client 会话提交的作业生效，开启 Checkpoint 是后续端到端 Exactly-Once 的前提（第 08 章）。

**（1）ODS：原始订单流**

```sql
CREATE TABLE ods_orders (
    order_id   BIGINT,
    user_id    STRING,
    category   STRING,
    amount     DECIMAL(10, 2),
    status     STRING,
    order_time STRING,
    event_time AS TO_TIMESTAMP(order_time, 'yyyy-MM-dd HH:mm:ss'),
    WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND
) WITH (
    'connector' = 'kafka',
    'topic' = 'ods_orders',
    'properties.bootstrap.servers' = 'kafka:29092',
    'properties.group.id' = 'flink-labs-ecommerce-ods',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'json'
);
```

要点：Kafka 源表声明了计算列 `event_time` 与 Watermark（容忍 5 秒乱序），`format = 'json'` 按字段名解析；容器内地址为 `kafka:29092`；脚本同时设置了 `table.exec.source.idle-timeout = '5 s'`，避免空闲分区拖住 Watermark。

**（2）DWD：清洗后的明细视图**

```sql
CREATE TEMPORARY VIEW dwd_orders AS
SELECT order_id, user_id, category, amount, event_time
FROM ods_orders
WHERE status = 'PAID'
  AND amount > 0
  AND user_id IS NOT NULL;
```

临时视图不落存储，只是逻辑定义；Watermark 会沿视图继续向下游传播。生产环境可把 DWD 物化到湖仓表（如 Paimon 主键表），供多个下游复用与回溯。

**（3）DWS + ADS：窗口聚合与结果输出**

```sql
INSERT INTO ads_category_gmv
SELECT
    window_start,
    window_end,
    category,
    COUNT(*)    AS order_cnt,
    SUM(amount) AS gmv
FROM TABLE(
    TUMBLE(TABLE dwd_orders, DESCRIPTOR(event_time), INTERVAL '10' SECOND)
)
GROUP BY window_start, window_end, category;
```

`TUMBLE` 是窗口 TVF（第 06 章）：每条明细按事件时间 `event_time` 分配到 10 秒滚动窗口，`GROUP BY window_start, window_end, category` 完成 DWS 聚合，结果写入 ADS 表 `ads_category_gmv`（`print` 连接器，实验用）。生产环境把 `print` 换成 Kafka Sink（`sink.delivery-guarantee = 'exactly-once'`、`sink.transactional-id-prefix`、`properties.transaction.timeout.ms = '900000'`，见 [02-kafka-pipeline.sql](../sql-labs/10-connectors/02-kafka-pipeline.sql)）或 OLAP 连接器即可。

### 7. Java 实现思路

Java 侧不重复造轮子，直接复用前面章节的组件：

| 能力 | 复用组件 | 复用要点 |
| --- | --- | --- |
| 事件时间与 Watermark | `com.flinkdocs.ch06.EventTimeWindowJob` | `forBoundedOutOfOrderness(Duration.ofSeconds(5))`、`withTimestampAssigner`、`withIdleness` |
| 10 秒滚动窗口聚合 | `com.flinkdocs.ch06.EventTimeWindowJob` | `TumblingEventTimeWindows.of(Duration.ofSeconds(10))` + `AggregateFunction` + `ProcessWindowFunction` |
| 累计与去重状态 | `com.flinkdocs.ch07.KeyedStateJob`、`com.flinkdocs.ch07.StateTtlJob` | `ValueState` 累计、`ListState` 最近记录、`StateTtlConfig` 去重 |
| Checkpoint 与重启策略 | `com.flinkdocs.ch08.CheckpointDemoJob#buildConfig` | `CheckpointingOptions`、`StateBackendOptions`、`RestartStrategyOptions` |
| Kafka 源与 Exactly-Once Sink | `com.flinkdocs.ch10.KafkaPipelineJob` | `KafkaSource`、`KafkaSink`、`DeliveryGuarantee.EXACTLY_ONCE`、`transaction.timeout.ms=900000` |
| 数据倾斜治理 | `com.flinkdocs.ch12.SkewedAggregationJob` | 加盐两阶段聚合，缓解爆款品类或大客户热点 |
| 自定义指标 | `com.flinkdocs.ch13.MetricsJob` | `Counter` / `Gauge` 上报到 Prometheus |
| 动态规则（风控） | `com.flinkdocs.ch07.BroadcastStateJob` | 规则流广播，阈值热更新 |

实现时按 `KafkaSource → 解析为 POJO → DWD 过滤 → Watermark → keyBy(category) → 10 秒滚动窗口聚合 → KafkaSink` 串联即可；JSON 解析的生产实现建议引入 Jackson 等成熟库并处理脏数据。

### 8. 监控与告警

启动监控栈：`cd docker && docker compose --profile monitoring up -d`，Prometheus 为 <http://localhost:9090>，Grafana 为 <http://localhost:3000>（`admin` / `admin`），预置面板在 `Flink` 文件夹下的 **Flink Labs Overview**。

```mermaid
flowchart LR
    Job["Flink 作业<br/>ODS → DWD → DWS → ADS"] -->|"Metrics Reporter<br/>:9249 /metrics"| Prom["Prometheus :9090"]
    Prom --> Graf["Grafana :3000<br/>Flink Labs Overview"]
    Prom -->|"告警规则评估"| Alert["告警<br/>Checkpoint 慢 / 繁忙度高 / 作业掉线"]
    Alert --> Ops["值班处理<br/>Web UI → 异常 / 反压 / 倾斜"]
    Ops -->|"扩容 / 调参 / Savepoint 升级"| Job
```

| 监控对象 | 指标 | 观察重点 |
| --- | --- | --- |
| Checkpoint 耗时 | `flink_jobmanager_job_lastCheckpointDuration` | 持续增长说明状态变大或反压严重 |
| Checkpoint 大小 | `flink_jobmanager_job_lastCheckpointSize` | 突增可能是状态泄漏或 key 基数膨胀 |
| 算子吞吐 | `flink_taskmanager_job_task_operator_numRecordsInPerSecond`、`...numRecordsOutPerSecond` | 输入输出是否平衡、是否跌零 |
| Task 繁忙度 | `flink_taskmanager_job_task_busyTimeMsPerSecond` | 接近 1000 表示该 subtask 几乎满载，需扩容或治理倾斜 |
| JVM 堆内存 | `flink_taskmanager_Status_JVM_Memory_Heap_Used` | 持续上升警惕 OOM |
| 集群状态 | `flink_jobmanager_numRegisteredTaskManagers`、`flink_jobmanager_numRunningJobs` | TM 掉线、作业异常重启 |

告警规则示例（基于已验证指标）：

1. Checkpoint 耗时告警：`flink_jobmanager_job_lastCheckpointDuration > 30000` 持续 5 分钟，提示检查反压与状态大小。
2. 繁忙度告警：`max by (job_name, task_name) (flink_taskmanager_job_task_busyTimeMsPerSecond) > 900` 持续 10 分钟，提示扩容或治理热点 key。
3. 集群/作业存活告警：`flink_jobmanager_numRegisteredTaskManagers < 1` 或 `flink_jobmanager_numRunningJobs == 0`，提示 TM 掉线或作业退出。
4. 业务口径告警：消费侧 Kafka lag 持续增长（可用 Kafka 自带工具或外部 exporter 观察），或窗口输出条数明显低于历史基线。

### 9. Savepoint 运维步骤

```bash
cd docker

# 1. 查看运行中的作业，记录 Job ID
docker compose exec jobmanager ./bin/flink list -r

# 2. 停止并触发 Savepoint（适合停机升级；记录返回的 Savepoint 路径）
docker compose exec jobmanager ./bin/flink stop --savepointPath file:///opt/flink/savepoints <job-id>

# 或只触发 Savepoint、作业继续运行
docker compose exec jobmanager ./bin/flink savepoint <job-id> file:///opt/flink/savepoints
```

Java 作业从 Savepoint 恢复（可修改并行度）：

```bash
docker compose exec jobmanager ./bin/flink run -s file:///opt/flink/savepoints/savepoint-xxxx \
  -c com.flinkdocs.ch08.CheckpointDemoJob \
  /opt/flink/java-labs/target/flink-labs-1.0.0.jar kafka:29092 file:///opt/flink/checkpoints
```

SQL 作业从 Savepoint 恢复：在新 SQL Client 会话中先设置路径，再执行与原来相同的 `CREATE TABLE` 与 `INSERT` 语句：

```sql
SET 'execution.savepoint.path' = 'file:///opt/flink/savepoints/savepoint-xxxx';
-- 随后执行相同的 CREATE TABLE / INSERT INTO 语句
```

注意：SQL 恢复时源表、目标表结构需与 Savepoint 兼容；Kafka 源会从 Savepoint 中记录的偏移量继续消费。若使用 `-f` 非交互模式，可加 `SET 'execution.attached' = 'false';` 让作业在后台运行。

### 10. 数据质量校验

| 校验维度 | 做法 | 实验中的体现 |
| --- | --- | --- |
| 格式与字段完整性 | JSON 解析失败、必填字段为空的记录进入死信队列或计数告警 | `user_id IS NOT NULL` 过滤 |
| 业务有效性 | 状态、金额范围校验 | `status = 'PAID' AND amount > 0` |
| 唯一性 | 按 `order_id` 去重（`ROW_NUMBER` 或状态 TTL） | 可扩展：`ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY order_time DESC)` |
| 汇总对账 | 同窗口 DWS 的 `SUM(gmv)`、`SUM(order_cnt)` 与 DWD 明细逐项核对 | 用离线或批模式回刷同口径数据比对 |
| 时效性 | 对比 `order_time` 与处理时间，监控 Watermark 滞后与 Kafka lag | 发送时间戳递增的测试消息观察窗口输出延迟 |
| 一致性 | 端到端 Exactly-Once、Savepoint 恢复不丢不重 | Checkpoint 开启 + Kafka 事务 Sink |

### 11. 验收标准

- [ ] 能画出 ODS → DWD → DWS → ADS 数据流并说明每层存储选型
- [ ] 能独立创建 `ods_orders` 主题并运行 `01-ecommerce-realtime.sql`，在 TaskManager 日志看到窗口结果
- [ ] 能解释脚本中 Watermark、窗口 TVF、Checkpoint 配置的作用，并说明为什么需要发送更晚的事件时间才能触发窗口
- [ ] 能给出 Java 实现思路并指出复用的 ch06 / ch07 / ch08 / ch10 / ch12 / ch13 组件
- [ ] 能完成一次 Savepoint 触发、停止与恢复（Java 与 SQL 至少各一种）
- [ ] 能在 Grafana 查看 **Flink Labs Overview**，并说出至少 3 个核心指标的含义

## 三、案例 2：实时风控

**场景**：同一用户 1 分钟内连续出现 3 笔大额交易（金额 > 1000）时触发风控告警。

**Java CEP 实现**：[CepFraudJob.java](../java-labs/src/main/java/com/flinkdocs/ch11/CepFraudJob.java)，本地运行：`cd java-labs && mvn -q compile exec:exec -Dexec.mainClass=com.flinkdocs.ch11.CepFraudJob`。

要点：

- `Pattern.<Transaction>begin("first").where(...).followedBy("second").where(...).followedBy("third").where(...).within(Duration.ofMinutes(1))`：`followedBy` 为非严格连续（允许中间穿插不满足条件的事件），`within` 限制整个模式的匹配时间跨度。
- CEP 基于事件时间工作：先用 `WatermarkStrategy.forMonotonousTimestamps().withTimestampAssigner(...)` 提取时间戳并生成 Watermark，再 `keyBy(user)` 后 `CEP.pattern(...)`。
- `patternStream.select(...)` 将匹配到的 `first / second / third` 组装成告警文本；生产环境应输出到告警主题并做幂等去重。

**SQL 实现**：[01-match-recognize.sql](../sql-labs/11-cep/01-match-recognize.sql)，运行：`cd docker && docker compose exec -T jobmanager ./bin/sql-client.sh -f /opt/sql-labs/11-cep/01-match-recognize.sql`。

脚本用 `VALUES` 构造固定交易数据，在 `MATCH_RECOGNIZE` 中按 `user_id` 分区、按 `tx_time` 排序，定义 `PATTERN (A B C)` 与 `DEFINE A AS amount > 1000, ...`，输出匹配起始时间、结束时间、笔数与总金额。流模式下源表需声明事件时间与 Watermark，并可用 `WITHIN INTERVAL '1' MINUTE` 限制匹配时间跨度。

**生产要点**：

- **状态规模**：CEP 会为每个 key 缓存进行中的部分匹配，必须用 `within` 限定最长匹配时间，避免状态无限增长；规则复杂时评估 key 基数与状态大小。
- **规则热更新**：阈值、规则列表变化频繁时，可参考 [BroadcastStateJob.java](../java-labs/src/main/java/com/flinkdocs/ch07/BroadcastStateJob.java)，把规则流广播到事件流，避免频繁重启作业。
- **超时与误报**：使用 `within` 的超时侧输出记录“未完成匹配”，用于调优规则；对同一用户短时间重复告警做合并与去重。

## 四、案例 3：CDC 入湖与实时数仓

**场景**：业务库（MySQL / PostgreSQL）的订单、用户、支付表变更需要实时同步到湖仓，并支撑实时明细查询与指标计算。典型链路：**MySQL / PostgreSQL（binlog / WAL）→ Flink CDC Source（全量 + 增量）→ Kafka（ODS 变更流）→ Flink SQL（DWD 清洗 / 打宽、DWS 聚合）→ Paimon / Iceberg（湖仓分层表）→ OLAP / Trino / Spark 查询与回刷**；同时 Flink SQL 可把结果写入 OLAP / Redis 供实时应用使用。

架构要点（概念为主，本节不提供不可直接运行的脚本，连接器细节见 [第 10 章](../10-connectors/README.md)）：

1. **全量 + 增量一体化**：CDC Source 先对存量表做一致性快照，再切换到 binlog / WAL 增量读取，无需额外部署同步工具。
2. **变更语义**：Kafka ODS 中保存 `+I / -U / +U / -D` 变更事件（如 debezium-json、canal-json 格式）；Flink SQL 用主键表语义写入湖仓，保证 upsert 正确。
3. **一致性**：Flink 作业开启 Checkpoint，Checkpoint 中保存 CDC 位点与湖表快照；故障恢复时从位点重放，配合湖仓的两阶段提交实现 Exactly-Once。
4. **Schema Evolution**：上游加列、改类型时，CDC 与湖仓格式需支持 schema 演进（Paimon / Iceberg 均支持），并评估下游兼容性。
5. **湖仓选型**：Paimon 面向流式更新与实时数仓，支持主键表、局部更新、流读流写与 Compaction；Iceberg 生态成熟、适合批流共享的湖存储。两者都需要关注小文件合并、分区设计与快照过期清理。
6. **资源与稳定性**：MySQL binlog 保留时长要覆盖最长故障恢复时间；关注 CDC Source 的反压、心跳与表结构变更事件；DWD 宽表打宽时优先使用 Lookup Join 或 Temporal Join，控制状态规模。
7. **分层落地**：ODS 保留变更流；DWD 做清洗、去重、维度退化（如订单宽表）；DWS 沉淀指标；ADS 面向应用输出到 OLAP / Redis / Kafka。

## 五、容量评估

容量评估回答：**需要多少 Kafka 分区、并行度、Slot、内存与磁盘，Checkpoint 能否在间隔内完成**。公式用于快速估算，最终以压测为准。

- **吞吐与并行度**：峰值吞吐 ≈ 峰值 QPS × 单条大小 ×（1 + 冗余系数）；并行度 ≈ ⌈峰值吞吐 ÷ 单 Subtask 实测吞吐⌉ × 安全系数（1.5 ~ 2）；Kafka Source 并行度 ≤ 主题分区数；所需 Slot 数（默认 Slot Sharing Group）= 作业内最大并行度，集群总 Slot = TM 数 × `taskmanager.numberOfTaskSlots`。
- **状态大小**：聚合状态 ≈ key 基数 × 单 key 字节数 × 开销系数（HashMap 常为估算值的 2~3 倍）；窗口状态 ≈ 窗口内记录数 × 单条大小，滑动窗口按元素落入的窗口个数放大；RocksDB 本地磁盘预留状态大小的 2~3 倍，HashMap 状态直接占用 JVM 堆内存。
- **Checkpoint 开销**：全量耗时 ≈ 状态大小 ÷ 快照上传吞吐（受网络与存储写带宽限制），增量 Checkpoint 只上传变更文件但依赖 RocksDB；`execution.checkpointing.interval` 应明显大于“Checkpoint 耗时 + `min-pause`”，`timeout` 取正常耗时的 3~5 倍；反压严重时评估 Unaligned Checkpoint（状态包含 in-flight 数据，会变大）。
- **内存与网络**：TM 内存需覆盖堆内存（HashMap 状态、用户对象）、托管内存（RocksDB）、网络缓冲与 JVM 元空间；网络缓冲不足会引发反压，大状态高吞吐场景需同步调大并压测。

**估算示例**：峰值 20,000 条/秒、单条 JSON 约 1 KB，原始吞吐约 20 MB/s；单 Subtask 实测处理 3,000 条/秒，则理论并行度约 7，取安全系数 2 后设为 14~16，Kafka 主题至少 16 分区，集群需提供 16 个可用 Slot。100 万用户、每用户状态约 100 字节，原始约 100 MB，计入对象开销约 250~300 MB，可用 HashMap；key 基数达千万级或需增量 Checkpoint 时应选 RocksDB / ForSt，并配置 TTL 清理冷 key。

## 六、上线检查清单（Checklist）

| 类别 | 检查项 |
| --- | --- |
| 版本与依赖 | Flink 2.3.1、Java 17；Kafka 连接器版本与 Flink 对齐（`5.1.0-2.3`）；无依赖冲突；Jar 已打包并验证可提交 |
| 资源配置 | JM / TM 内存、Slot 数、作业并行度、Kafka 分区数匹配；磁盘容量满足状态与 Checkpoint；已完成压测 |
| 容错与状态 | Checkpoint 间隔 / 超时 / `min-pause` / 并发数 / 外部化保留策略；状态后端选型（hashmap / rocksdb / forst）；重启策略；状态 TTL；高可用配置 |
| 语义正确性 | Kafka 源起始偏移策略明确；Sink 端到端 Exactly-Once（事务超时对齐 Broker）；重复消费与幂等方案；数据质量校验与对账 |
| 监控告警 | Prometheus 采集正常；Checkpoint 耗时/大小、吞吐、繁忙度、堆内存、TM 数量、运行作业数均有面板与告警；日志已集中收集 |
| 安全 | 认证授权、REST / Web UI 保护、TLS / SASL、密钥通过 Secret Manager 注入而非明文写入代码或配置仓库 |
| 运维流程 | 发布、回滚、扩缩容均基于 Savepoint；升级演练；Checkpoint / Savepoint 目录权限与清理策略；值班与故障预案 |
| 文档与演练 | 架构图、数据模型、口径说明、Runbook、告警处置手册；完成一次故障恢复演练 |

## 七、最佳实践

1. **先定义口径，再写 SQL**：DWD 的过滤条件、DWS 的窗口与维度是口径的核心，口径变更需版本化并回刷。
2. **Source 层尽早声明 Watermark**：Watermark 沿视图与算子传播，越靠近 Source 越早推进，窗口触发越及时。
3. **为长期运行的有状态算子设置 TTL**：无界 key 的 `GROUP BY`、Regular Join、去重状态必须有清理策略（`table.exec.state.ttl` 或 State TTL）。
4. **让并行度与分区数对齐**：Kafka 分区数决定 Source 最大并行度，也影响下游 keyBy 的分布均匀性。
5. **状态后端按规模选择**：小状态用 HashMap，大状态用 RocksDB（增量 Checkpoint），云上可评估 ForSt 存算分离；变更状态后端需从 Savepoint 恢复并验证兼容性。
6. **把 Checkpoint 当作一等公民**：间隔、超时、`min-pause`、外部化策略与存储容量一起规划；监控 Checkpoint 耗时趋势而非只看成功与否。
7. **监控从“能用”到“可定位”**：至少覆盖吞吐、繁忙度、Checkpoint、堆内存、集群存活五类指标，告警阈值基于基线而非拍脑袋。
8. **所有变更都走 Savepoint**：升级、扩缩容、SQL 逻辑变更前先触发 Savepoint，恢复后校验状态与输出。

## 八、常见坑

| 现象 | 原因 | 处理 |
| --- | --- | --- |
| 窗口结果迟迟不输出 | Watermark 未越过 `window_end`；数据时间戳未推进；Kafka 空闲分区拖住 Watermark；JSON 时间字段解析失败为 `NULL` | 发送更晚 `order_time` 的消息；设置 `table.exec.source.idle-timeout`；检查 Watermark 表达式与源表事件时间字段，必要时用 `STRING` + `TO_TIMESTAMP` 计算列 |
| SQL Client 看不到 `print` 输出 | `print` 写到 TaskManager 标准输出 | `docker compose logs -f taskmanager` 查看 |
| Kafka 作业启动报事务超时 | Flink 默认事务超时大于 Broker 的 `transaction.max.timeout.ms` | 设置 `properties.transaction.timeout.ms = '900000'`（与 Broker 默认对齐） |
| 作业长期运行后状态暴涨 | `GROUP BY` / Regular Join / 去重状态无 TTL，key 基数持续增长 | 设置 `table.exec.state.ttl` 或 State TTL，评估 key 基数与窗口大小 |
| Checkpoint 一直超时 | 反压严重、状态过大、间隔小于耗时、存储带宽不足 | 定位反压；增大间隔与超时；开启增量或 Unaligned Checkpoint；扩容 |
| Savepoint 恢复失败 | 表结构或算子拓扑不兼容；路径不存在或权限不足 | 保持源表 / 目标表结构兼容；确认 `file:///opt/flink/savepoints` 挂载与权限 |
| 作业提交报资源不足 | 并行度总和超过集群 Slot 数 | 调整并行度或 `taskmanager.numberOfTaskSlots`，或减少同时运行的作业 |
| 时区 / 时间解析异常 | 字符串时间与 `TIMESTAMP` 格式不匹配 | 统一使用 `yyyy-MM-dd HH:mm:ss` 等 JSON 时间格式，或显式指定格式 |

## 九、本章小结

- 实时数仓按 **ODS（贴源）→ DWD（明细）→ DWS（汇总）→ ADS（应用）** 分层；Kafka 承担 ODS 缓冲，湖仓承担 DWD / DWS 长期存储，OLAP / Redis / Kafka 承载 ADS。
- 综合项目用一条 Flink SQL 链路演示了四层：Kafka `ods_orders` → `dwd_orders` 视图过滤 → 10 秒滚动窗口聚合 → `ads_category_gmv`。
- Java 实现复用 ch06 时间窗口、ch07 状态、ch08 Checkpoint、ch10 Kafka Exactly-Once、ch12 倾斜治理、ch13 指标。
- 生产可用性依赖监控告警、Savepoint 运维流程、数据质量校验与上线检查清单。
- 实时风控用 CEP（Pattern API / `MATCH_RECOGNIZE`），CDC 入湖用 Flink CDC → Kafka → Flink SQL → Paimon / Iceberg；容量评估最终以压测为准。

## 十、自测题

1. **简答题**：ODS、DWD、DWS、ADS 各自的职责是什么？分别适合用什么存储？
2. **操作题**：运行 `01-ecommerce-realtime.sql` 后发送了一条 `order_time = 10:00:01` 的消息，为什么没有立刻看到窗口输出？如何让窗口尽快输出？
3. **简答题**：SQL 作业从 Savepoint 恢复的步骤是什么？恢复时需要注意什么？
4. **场景题**：一个实时数仓作业需要长期运行，状态持续增长，你会从哪些方面排查与治理？

<details>
<summary>参考答案</summary>

1. ODS 贴源采集、保留原始格式，适合 Kafka / 对象存储 / 湖仓原始表；DWD 清洗过滤去重、形成统一口径明细，适合湖仓表（Paimon / Iceberg）；DWS 按主题粒度汇总指标，适合湖仓表或 OLAP；ADS 面向具体应用输出结果，适合 OLAP、Redis、Kafka。
2. Watermark 为 `event_time - 5 秒`，该消息使 Watermark 只到 `10:00:05`，尚未越过窗口结束时间 `10:00:10`。继续发送 `order_time` 更晚的消息（如 `10:00:20`），Watermark 越过 `10:00:10` 后窗口触发并输出；若 Kafka 多分区中存在空闲分区，还需设置 `table.exec.source.idle-timeout` 避免空闲分区拖住 Watermark。
3. 在新 SQL Client 会话中先执行 `SET 'execution.savepoint.path' = 'file:///opt/flink/savepoints/savepoint-xxxx';`，再执行与原来相同的 `CREATE TABLE` 与 `INSERT` 语句。注意源表 / 目标表结构与 Savepoint 兼容、路径存在且容器有权限、Kafka 源偏移量从 Savepoint 继续。
4. 先看 Checkpoint 大小与耗时趋势、算子吞吐与繁忙度、堆内存使用；检查是否有无 TTL 的 `GROUP BY`、Regular Join、去重或 CEP 状态；设置 `table.exec.state.ttl` / State TTL；评估窗口长度与滑动步长；必要时切换 RocksDB / ForSt 并开启增量 Checkpoint；治理数据倾斜与热点 key；变更前用 Savepoint 保护现场。

</details>

## 十一、官方参考

- Flink 2.3 文档 · 概念与架构：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/concepts/overview/>
- Flink 2.3 文档 · Table API & SQL 概览：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/table/overview/>
- Flink 2.3 文档 · Kafka 连接器：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/connectors/table/kafka/>
- Flink 2.3 文档 · Checkpointing：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/ops/state/checkpoints/>
- Flink 2.3 文档 · Savepoints：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/ops/state/savepoints/>
- Flink 2.3 文档 · Metrics Reporter（Prometheus）：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/deployment/metric_reporters/>
- Flink CDC 文档：<https://nightlies.apache.org/flink/flink-cdc-docs-stable/>
- Apache Paimon 文档：<https://paimon.apache.org/docs/master/>
- Apache Iceberg 文档：<https://iceberg.apache.org/docs/latest/>
- Apache Kafka 文档：<https://kafka.apache.org/documentation/>
