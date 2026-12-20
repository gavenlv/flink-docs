# 本地实验环境（Docker Compose）

本目录提供一套开箱即用的本地 Flink 实验环境，所有章节的 SQL / Java 实验都基于它完成。

## 1. 组件与端口

| 服务 | 容器名 | 镜像 | 端口 | 说明 |
| --- | --- | --- | --- | --- |
| JobManager | `flink-jobmanager` | 本地构建 `flink-labs:2.3.1` | `8081` Web UI / REST | 集群主节点，SQL Client 也在这里执行 |
| TaskManager | `flink-taskmanager` | 本地构建 `flink-labs:2.3.1` | 内部 `9249` 指标 | 4 个 Task Slot，2 GB 内存 |
| Kafka | `flink-kafka` | `apache/kafka:4.1.0` | `9092`（宿主机） | 单节点 KRaft 模式，容器内地址 `kafka:29092` |
| Prometheus（可选） | `flink-prometheus` | `prom/prometheus:latest` | `9090` | 采集 Flink Metrics |
| Grafana（可选） | `flink-grafana` | `grafana/grafana:latest` | `3000` | 预置 Flink 监控面板 |

自定义镜像 `docker/Dockerfile` 在官方 `flink:2.3.1-scala_2.12-java17` 基础上补充了：

- `flink-sql-connector-kafka-5.1.0-2.3.jar`：Kafka SQL 连接器（含 Kafka 客户端与 Format 依赖）
- `flink-metrics-prometheus-2.3.1.jar`：Prometheus 指标上报器

## 2. 目录挂载

容器内路径与仓库目录的对应关系：

| 容器内路径 | 宿主机路径 | 用途 |
| --- | --- | --- |
| `/opt/sql-labs` | `../sql-labs`（只读） | 各章节 SQL 实验脚本 |
| `/opt/flink/java-labs` | `../java-labs`（只读） | Java 实验工程，作业 Jar 位于 `/opt/flink/java-labs/target/flink-labs-1.0.0.jar` |
| `/opt/flink/data` | `./data` | Filesystem 连接器读写的数据目录 |
| `/opt/flink/checkpoints` | `./checkpoints` | Checkpoint 持久化目录 |
| `/opt/flink/savepoints` | `./savepoints` | Savepoint 目录 |

> 以上目录已加入 `.gitignore`，实验产生的数据不会被提交。

## 3. 常用命令

以下命令均在 `docker/` 目录下执行：

```bash
# 构建自定义镜像并启动核心服务（JobManager + TaskManager + Kafka）
docker compose up -d --build

# 查看服务状态
docker compose ps

# 查看 JobManager 日志
docker compose logs -f jobmanager

# 查看 TaskManager 日志（print 连接器的输出通常在这里）
docker compose logs -f taskmanager

# 启动可选监控组件
docker compose --profile monitoring up -d

# 停止服务（保留数据）
docker compose down

# 停止并清理数据卷（Kafka 数据、容器）
docker compose down -v
```

## 4. 运行 SQL 实验

### 方式一：非交互执行脚本

```bash
docker compose exec -T jobmanager ./bin/sql-client.sh -f /opt/sql-labs/03-quickstart/01-hello-datagen.sql
```

### 方式二：交互式 SQL Client

```bash
docker compose exec jobmanager ./bin/sql-client.sh
```

进入后可直接输入 SQL，常用命令：

```sql
-- 查看帮助
HELP;

-- 设置结果展示模式：tableau / changelog / table
SET 'sql-client.execution.result-mode' = 'tableau';

-- 设置批 / 流执行模式
SET 'execution.runtime-mode' = 'streaming';

-- 查看配置
SHOW;
```

退出：`QUIT;` 或 `Ctrl+D`。

> **提示**：带 `INSERT INTO` 的流作业会持续运行；在 `-f` 模式下可以按 `Ctrl+C` 结束客户端进程。若需要后台运行，可加 `-Dexecution.attached=false` 或使用 `-f` 配合 `SET 'execution.attached' = 'false';`。

## 5. 提交 Java 作业

```bash
# 在仓库根目录编译并打包（需要 JDK 17 + Maven）
cd java-labs
mvn -q clean package -DskipTests

# 提交到 Docker 集群（java-labs 目录已挂载到 /opt/flink/java-labs）
cd ../docker
docker compose exec jobmanager ./bin/flink run -c com.flinkdocs.ch03.WordCountJob /opt/flink/java-labs/target/flink-labs-1.0.0.jar
```

没有本地 JDK/Maven 时，可用 Maven 容器构建：

```bash
cd java-labs
docker run --rm -v "${PWD}:/workspace" -w /workspace maven:3.9-eclipse-temurin-17 mvn -q clean package -DskipTests
```

常用运维命令：

```bash
# 查看作业列表
docker compose exec jobmanager ./bin/flink list

# 查看运行中的作业
docker compose exec jobmanager ./bin/flink list -r

# 取消作业
docker compose exec jobmanager ./bin/flink cancel <job-id>

# 触发 Savepoint
docker compose exec jobmanager ./bin/flink savepoint <job-id> file:///opt/flink/savepoints

# 从 Savepoint 恢复
docker compose exec jobmanager ./bin/flink run -s file:///opt/flink/savepoints/savepoint-xxxx -c com.flinkdocs.ch03.WordCountJob /opt/flink/java-labs/target/flink-labs-1.0.0.jar
```

## 6. 使用 Kafka

```bash
# 查看主题列表
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:29092 --list

# 创建主题（3 分区）
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:29092 --create --topic orders --partitions 3 --replication-factor 1

# 生产消息（交互输入）
docker compose exec kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:29092 --topic orders

# 消费消息（从头消费）
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:29092 --topic orders --from-beginning
```

Flink 作业连接 Kafka 时：

- 容器内（Flink → Kafka）：`properties.bootstrap.servers = 'kafka:29092'`
- 宿主机工具（本地 Java 程序 → Kafka）：`bootstrap.servers = localhost:9092`

## 7. 监控（可选）

```bash
docker compose --profile monitoring up -d
```

- Prometheus：<http://localhost:9090>，可查询 `flink_jobmanager_job_lastCheckpointDuration` 等指标
- Grafana：<http://localhost:3000>，账号 `admin` / `admin`，面板位于 `Flink` 文件夹下的 **Flink Labs Overview**

## 8. 常见问题

| 现象 | 原因与处理 |
| --- | --- |
| `8081` 端口被占用 | 修改 `docker-compose.yml` 中 `ports` 映射，例如 `"18081:8081"` |
| 构建镜像时下载 Jar 失败 | 网络无法访问 Maven Central，可配置代理或在能联网的机器上预先下载 Jar 放入 `docker/` 后调整 Dockerfile 使用 `COPY` |
| Kafka 启动慢、Flink 一直等待 | 首次启动需初始化 KRaft 元数据，等待 `docker compose ps` 中 Kafka 变为 `healthy` |
| `print` 连接器看不到输出 | 流作业输出在 TaskManager 日志中：`docker compose logs -f taskmanager`；也可以在 SQL Client 中直接 `SELECT` 用 tableau 模式查看 |
| Checkpoint 报目录无权限 | 清理 `docker/checkpoints` 后重启；或确认 Docker Desktop 已允许挂载该目录 |
| 内存不足 / 容器被 OOM Kill | 在 Docker Desktop 中调大内存限制，或降低 `taskmanager.memory.process.size` 与 `jobmanager.memory.process.size` |
| 想重置环境 | `docker compose down -v`，并删除 `data/`、`checkpoints/`、`savepoints/` 下的实验产物 |
