# 第 03 章 环境搭建与快速上手

> 所属阶段：阶段一 · 入门筑基 ｜ 难度：⭐ ｜ 前置章节：[第 02 章 架构与核心概念](../02-architecture/README.md)

## 学习目标

学完本章，你将能够：

- 使用 Docker Compose 一键启动 Flink 2.3.1 本地集群（JobManager + TaskManager + Kafka）
- 看懂 Flink Web UI 的作业列表、拓扑图与关键指标
- 使用 SQL Client 提交第一个 Flink SQL 作业并看到结果
- 编写并运行第一个 Java DataStream 作业（本地与集群两种方式）
- 掌握 Kafka 主题创建、生产、消费的基本命令
- 熟悉后续章节都会用到的常用运维命令

## 本章导读

Flink 是一门“必须动手”的技术。很多概念（并行度、Slot、状态、Checkpoint）只有在真实跑起作业、打开 Web UI 观察之后才会变得具体。本章先把实验环境搭好，跑通 SQL 与 Java 两条路线的第一个作业；后续每一章都会在这个环境上继续实验。

```mermaid
flowchart LR
    subgraph Host["宿主机（你的电脑）"]
        Browser["浏览器<br/>localhost:8081"]
        SQL["docker compose exec<br/>sql-client.sh"]
        CLI["docker compose exec<br/>flink run"]
        KafkaCli["kafka-topics.sh /<br/>console-producer"]
    end
    subgraph Docker["Docker 网络 flink-net"]
        JM["JobManager<br/>flink-jobmanager:8081"]
        TM["TaskManager<br/>4 slots"]
        Kafka["Kafka 4.1.0<br/>kafka:29092"]
    end
    Browser --> JM
    SQL --> JM
    CLI --> JM
    JM --> TM
    TM <--> Kafka
    KafkaCli --> Kafka
```

## 一、启动本地实验环境

### 1. 环境要求

| 软件 | 版本要求 | 说明 |
| --- | --- | --- |
| Docker Desktop | 24+（含 Compose v2） | 运行 Flink、Kafka、可选监控组件 |
| 内存 | 建议给 Docker 分配 ≥ 8 GB | JM 1.6 GB + TM 2 GB + Kafka 约 1 GB |
| 磁盘 | 预留 ≥ 10 GB | 镜像、Kafka 数据、Checkpoint |
| JDK 17 + Maven 3.9（可选） | 运行 Java 实验需要 | 也可使用 Maven 容器，见第 4 节 |

### 2. 启动集群

```bash
cd docker
docker compose up -d --build
docker compose ps
```

首次启动会构建自定义 Flink 镜像（在官方 `flink:2.3.1-scala_2.12-java17` 基础上加入 Kafka SQL 连接器与 Prometheus Reporter），并拉取 `apache/kafka:4.1.0` 镜像，需要几分钟。

看到以下服务均为 `Up`（Kafka 为 `healthy`）即启动成功：

| 服务 | 容器名 | 访问地址 | 作用 |
| --- | --- | --- | --- |
| JobManager | `flink-jobmanager` | <http://localhost:8081> | 集群管理、Web UI、REST API |
| TaskManager | `flink-taskmanager` | 内部指标端口 `9249` | 执行 Task（4 个 Slot） |
| Kafka | `flink-kafka` | 宿主机 `localhost:9092` / 容器内 `kafka:29092` | 消息队列（KRaft 单节点） |

> 可选：`docker compose --profile monitoring up -d` 启动 Prometheus（<http://localhost:9090>）与 Grafana（<http://localhost:3000>，admin / admin），第 13 章会用到。

### 3. 目录挂载关系

| 容器内路径 | 宿主机路径 | 用途 |
| --- | --- | --- |
| `/opt/sql-labs` | `sql-labs/`（只读） | 各章节 SQL 实验脚本 |
| `/opt/flink/java-labs` | `java-labs/`（只读） | Java 实验工程与打包 Jar |
| `/opt/flink/data` | `docker/data/` | Filesystem 连接器输出 |
| `/opt/flink/checkpoints` | `docker/checkpoints/` | Checkpoint 数据 |
| `/opt/flink/savepoints` | `docker/savepoints/` | Savepoint 数据 |

## 二、认识 Flink Web UI

浏览器打开 <http://localhost:8081>，重点看四个区域：

1. **Overview**：集群概览，`Task Slots` 显示 `4`（来自 `taskmanager.numberOfTaskSlots: 4`），`Task Managers` 显示 `1`。
2. **Running Jobs / Completed Jobs**：所有已提交作业的列表、状态、耗时。
3. **作业详情 → Overview**：查看 JobGraph 拓扑图，每个方框是一个算子（Operator），方框里的数字是并行度，连线上的数字是数据交换的字节/记录数。
4. **作业详情 → Checkpoints / Metrics**：Checkpoint 历史与各类指标（第 08、13 章重点）。

```mermaid
flowchart LR
    S["Source: datagen<br/>并行度 1"] --> F["Calc(计算列)<br/>并行度 1"] --> K["Sink: print<br/>并行度 1"]
```

## 三、实验 1：第一个 Flink SQL 作业

### 1. 运行脚本

```bash
cd docker
docker compose exec -T jobmanager ./bin/sql-client.sh -f /opt/sql-labs/03-quickstart/01-hello-datagen.sql
```

脚本内容见 [01-hello-datagen.sql](../sql-labs/03-quickstart/01-hello-datagen.sql)，核心步骤：

1. `SET 'execution.runtime-mode' = 'batch'`：批模式，`datagen` 生成 5 条数据后作业结束；
2. `CREATE TABLE source_orders (...) WITH ('connector'='datagen', ...)`：定义源表；
3. `CREATE TABLE sink_print (...) WITH ('connector'='print')`：定义 print 目标表；
4. `INSERT INTO sink_print SELECT ... FROM source_orders`：提交作业。

SQL Client 输出中会看到：

```text
[INFO] Execute statement succeeded.
[INFO] SQL update statement has been successfully submitted to the cluster:
Job ID: 1a2b3c4d5e6f7a8b9c0d1e2f3a4b5c6d
```

### 2. 查看结果

`print` 连接器把每条结果写到 TaskManager 标准输出：

```bash
docker compose logs -f taskmanager
# 输出示例：
# +I[1, 2, 45.00, 2026-12-19T14:30:01.123]
```

也可以在 Web UI 的 **Completed Jobs** 中看到刚结束的作业，点击进入查看拓扑图与执行时间。

> **小实验**：把脚本中的 `execution.runtime-mode` 改为 `streaming`，`rows-per-second` 改为 `1`，去掉 `number-of-rows`，再运行一次。作业会持续运行，每秒输出一条；在 Web UI 的 Running Jobs 中观察它，最后用 `Ctrl+C` 结束客户端并用 `./bin/flink cancel <job-id>` 取消作业。

## 四、实验 2：交互式 SQL Client

```bash
docker compose exec jobmanager ./bin/sql-client.sh
```

进入后依次输入：

```sql
-- 设置结果展示模式为 tableau（表格）
SET 'sql-client.execution.result-mode' = 'tableau';
SET 'execution.runtime-mode' = 'batch';

-- 直接查询内联数据
SELECT name, COUNT(*) AS cnt
FROM (VALUES ('Bob'), ('Alice'), ('Greg'), ('Bob')) AS t(name)
GROUP BY name;
```

输出：

```text
+-------+-----+
|  name | cnt |
+-------+-----+
| Alice |   1 |
|   Bob |   2 |
|  Greg |   1 |
+-------+-----+
3 rows in set
```

常用命令：

| 命令 | 说明 |
| --- | --- |
| `HELP;` | 查看所有命令帮助 |
| `SHOW;` | 查看当前会话所有配置 |
| `SET 'key' = 'value';` | 修改当前会话配置 |
| `QUIT;` 或 `Ctrl+D` | 退出 SQL Client |

完整脚本见 [02-hello-values.sql](../sql-labs/03-quickstart/02-hello-values.sql)，可直接 `-f` 运行。

## 五、实验 3：第一个 Java 作业

### 1. 代码

打开 [WordCountJob.java](../java-labs/src/main/java/com/flinkdocs/ch03/WordCountJob.java)，核心代码：

```java
StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
env.setParallelism(1);

DataStream<String> lines = env.fromData(
        "hello flink", "hello world", "flink streaming", "hello flink");

DataStream<Tuple2<String, Integer>> counts = lines
        .flatMap((String line, Collector<String> out) -> {
            for (String word : line.toLowerCase().split("\\s+")) {
                out.collect(word);
            }
        })
        .returns(Types.STRING)
        .map(word -> Tuple2.of(word, 1))
        .returns(Types.TUPLE(Types.STRING, Types.INT))
        .keyBy(value -> value.f0)
        .sum(1);

counts.print("wordcount");
env.execute("WordCountJob");
```

这段代码体现了 DataStream API 的四个基本步骤：**Source（fromData）→ Transformation（flatMap / map / keyBy / sum）→ Sink（print）→ execute**。第 04 章会系统讲解。

### 2. 方式一：本地运行（无需 Docker 集群）

```bash
cd java-labs
mvn -q compile exec:exec -Dexec.mainClass=com.flinkdocs.ch03.WordCountJob
```

预期输出（节选）：

```text
wordcount> (flink,3)
wordcount> (hello,3)
wordcount> (world,1)
wordcount> (streaming,1)
```

> 为什么用 `exec:exec` 而不是 `exec:java`？原因见 [java-labs/README.md](../java-labs/README.md)。

### 3. 方式二：提交到 Docker 集群

```bash
cd java-labs
mvn -q clean package -DskipTests

cd ../docker
docker compose exec jobmanager ./bin/flink run \
  -c com.flinkdocs.ch03.WordCountJob \
  /opt/flink/java-labs/target/flink-labs-1.0.0.jar

docker compose logs taskmanager | grep 'wordcount>'
```

提交后终端会输出 `Job has been submitted with JobID ...`，在 Web UI 的 Completed Jobs 中也能看到该作业。

```mermaid
sequenceDiagram
    participant Dev as 开发者
    participant Maven as Maven 打包
    participant CLI as Flink CLI
    participant JM as JobManager
    participant TM as TaskManager
    participant UI as Web UI / 日志
    Dev->>Maven: mvn package 生成薄 Jar
    Maven-->>Dev: target/flink-labs-1.0.0.jar
    Dev->>CLI: flink run -c 主类 Jar
    CLI->>CLI: 生成 JobGraph
    CLI->>JM: 提交作业
    JM->>TM: 调度并部署 Task
    TM->>TM: fromData → flatMap → keyBy → sum → print
    TM-->>UI: 输出 wordcount> (flink,3) 等结果
    Dev->>UI: 打开 localhost:8081 查看作业状态
```

## 六、实验 4：Kafka 快速体验

后续章节大量使用 Kafka，这里先熟悉基本命令：

```bash
# 创建主题
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:29092 --create --topic demo-topic \
  --partitions 3 --replication-factor 1

# 查看主题
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:29092 --list

# 生产消息（输入后回车，Ctrl+C 退出）
docker compose exec kafka /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:29092 --topic demo-topic

# 消费消息
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:29092 --topic demo-topic --from-beginning
```

记住两个地址：

- **Flink 容器内**访问 Kafka：`kafka:29092`
- **宿主机上的工具/本地程序**访问 Kafka：`localhost:9092`

## 七、常用运维命令速查

以下命令在 `docker/` 目录执行：

```bash
# 查看集群与作业
docker compose ps
docker compose logs -f jobmanager
docker compose logs -f taskmanager
docker compose exec jobmanager ./bin/flink list -r          # 运行中的作业
docker compose exec jobmanager ./bin/flink list -a          # 所有作业

# 取消作业
docker compose exec jobmanager ./bin/flink cancel <job-id>

# 触发 Savepoint
docker compose exec jobmanager ./bin/flink savepoint <job-id> file:///opt/flink/savepoints

# 停止并触发 Savepoint（第 08 章）
docker compose exec jobmanager ./bin/flink stop --savepointPath file:///opt/flink/savepoints <job-id>

# 停止并清理环境
docker compose down
docker compose down -v
```

## 八、常见问题

| 现象 | 原因与处理 |
| --- | --- |
| 8081 打不开 | 等待 10~20 秒让容器完成启动；`docker compose logs jobmanager` 查看是否报错；检查端口占用 |
| `docker compose up` 卡在 Kafka healthy | 首次启动初始化 KRaft 元数据较慢，等待 30 秒；若仍失败查看 `docker compose logs kafka` |
| SQL Client 报找不到 connector | 镜像构建失败或未完成，执行 `docker compose up -d --build --force-recreate` 重新构建 |
| Java 作业提交报 `ClassNotFoundException` | 忘记 `mvn package`，或 Jar 路径不是 `/opt/flink/java-labs/target/flink-labs-1.0.0.jar` |
| TaskManager 日志看不到 print 输出 | print 输出在 `taskmanager` 容器；批作业很快结束，使用 `docker compose logs taskmanager \| grep '+I['` |
| 容器内存不足 | Docker Desktop → Settings → Resources 调大内存，或减小 `taskmanager.memory.process.size` |

## 九、本章小结

- 本地实验环境由 **JobManager + TaskManager + Kafka** 组成，通过 Docker Compose 管理，`sql-labs/` 与 `java-labs/` 已挂载进容器。
- Flink SQL 作业的典型流程：`CREATE TABLE ... WITH (...)` 定义源表与目标表 → `INSERT INTO` 提交作业。
- DataStream 作业的典型流程：`env.fromData(...)` → 一系列 Transformation → `sinkTo(...)` / `print()` → `env.execute()`。
- 容器内访问 Kafka 用 `kafka:29092`，宿主机用 `localhost:9092`。
- Web UI（8081）是观察作业拓扑、并行度、Checkpoint 与指标的第一入口。

## 十、自测题

1. **选择题**：Flink 容器内的作业连接同一 Docker 网络中的 Kafka，应使用哪个地址？
   A. `localhost:9092`　B. `kafka:29092`　C. `localhost:29092`　D. `kafka:9092`
2. **简答题**：SQL Client 中 `SET 'execution.runtime-mode' = 'batch'` 与 `'streaming'` 有什么区别？
3. **操作题**：不修改脚本文件，如何让 `01-hello-datagen.sql` 持续每秒输出一条数据？
4. **简答题**：为什么在本地运行 Java 实验时推荐 `mvn compile exec:exec` 而不是 `mvn exec:java`？

<details>
<summary>参考答案</summary>

1. **B**。容器内通过 Docker 网络的服务名与内部监听端口访问：`kafka:29092`；`localhost:9092` 是宿主机映射端口。
2. `batch` 模式适合有界数据，作业处理完输入后结束并输出最终结果；`streaming` 模式面向无界流，聚合等算子会持续输出更新（changelog），作业通常长期运行。
3. 将 `SET 'execution.runtime-mode' = 'streaming'`，删除 `'number-of-rows' = '5'`，并设置较小的 `'rows-per-second' = '1'`，即可持续生成数据。
4. `exec:java` 直接运行在 Maven JVM 中，线程上下文类加载器与 Flink 期望的不一致，Table API 等场景可能报 `ClassNotFoundException`；`exec:exec` 启动独立 JVM，类加载行为与生产提交一致。

</details>

## 十一、官方参考

- Flink 2.3 文档 · SQL Client：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/table/sqlclient/>
- Flink 2.3 文档 · Standalone 部署（Docker）：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/deployment/resource-providers/standalone/docker/>
- Flink 2.3 文档 · 作业提交 CLI：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/deployment/cli/>
- Flink 2.3 文档 · DataStream API 概览：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/datastream/overview/>
- Apache Kafka 文档：<https://kafka.apache.org/documentation/>
