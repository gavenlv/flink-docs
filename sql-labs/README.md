# Flink SQL 实验脚本索引（sql-labs）

本目录按章节编号存放 Flink SQL 实验脚本，全部在本地 Docker 环境验证通过（Flink 2.3.1）。

## 运行方式

```bash
cd docker
docker compose up -d --build

# 运行单个脚本
docker compose exec -T jobmanager ./bin/sql-client.sh -f /opt/sql-labs/<章节>/<脚本>.sql

# 进入交互式 SQL Client
docker compose exec jobmanager ./bin/sql-client.sh
```

- 批模式脚本会在 SQL Client 中直接打印结果；
- 流模式脚本使用有界 datagen 源 + `print` 连接器，结果输出到 TaskManager 日志：
  `docker compose logs -f taskmanager | grep '+I['`
- Kafka 相关脚本为长运行作业，运行后会返回 Job ID；用
  `docker compose exec jobmanager ./bin/flink list -r` 查看，`./bin/flink cancel <job-id>` 取消。

## 脚本清单

| 章节 | 脚本 | 主题 | 模式 |
| --- | --- | --- | --- |
| 03 | `03-quickstart/01-hello-datagen.sql` | 第一个 SQL 作业：datagen → print | batch |
| 03 | `03-quickstart/02-hello-values.sql` | VALUES 内联查询与聚合 | batch |
| 04 | `04-datastream-basics/01-functions-and-filter.sql` | WHERE 过滤、计算列 | batch |
| 04 | `04-datastream-basics/02-aggregation.sql` | GROUP BY、条件聚合 | batch |
| 05 | `05-sql-basics/01-ddl-and-dml.sql` | 计算列、CASE WHEN、写入 print | batch |
| 05 | `05-sql-basics/02-builtin-functions.sql` | 常用内置函数 | batch |
| 06 | `06-time-watermark/01-watermark-and-tumble-window.sql` | Watermark + 滚动窗口 TVF | streaming |
| 06 | `06-time-watermark/02-window-tvf-types.sql` | HOP / CUMULATE / SESSION 窗口 TVF | streaming |
| 07 | `07-state/01-streaming-aggregation.sql` | 有状态聚合与 changelog 更新 | streaming |
| 07 | `07-state/02-dedup-row-number.sql` | ROW_NUMBER 去重 | batch |
| 07 | `07-state/03-state-ttl.sql` | 聚合状态 TTL | streaming |
| 08 | `08-checkpoint/01-checkpoint-config.sql` | Checkpoint / 重启策略 / 状态后端配置 | streaming |
| 08 | `08-checkpoint/02-kafka-savepoint-job.sql` | Kafka 有状态作业（Savepoint 演练） | streaming |
| 09 | `09-table-api/01-joins.sql` | INNER / LEFT JOIN | batch |
| 09 | `09-table-api/02-window-topn.sql` | 窗口 TopN | streaming |
| 10 | `10-connectors/01-filesystem-sink.sql` | Filesystem JSON 输出 | batch |
| 10 | `10-connectors/02-kafka-pipeline.sql` | Kafka → SQL 清洗 → Kafka（Exactly-Once） | streaming |
| 11 | `11-cep/01-match-recognize.sql` | MATCH_RECOGNIZE 连续大额交易 | batch |
| 12 | `12-performance/01-two-phase-agg-and-minibatch.sql` | 两阶段聚合、MiniBatch、EXPLAIN | streaming |
| 18 | `18-production-practice/01-ecommerce-realtime.sql` | 电商实时分析 ODS → DWD → DWS → ADS | streaming |

## 注意事项

1. 所有脚本都显式设置 `execution.runtime-mode` 与 `sql-client.execution.result-mode`，避免依赖默认配置。
2. 流模式脚本的结果通常需要查看 TaskManager 日志；如果希望在 SQL Client 中直接看结果，可改用
   `SELECT` 查询（`tableau` 模式）或交互式执行。
3. `print` 连接器的输出在 TaskManager 标准输出中，前缀为 `+I[`（追加）或 `+U/-U/+D`（更新）。
4. Kafka SQL 连接器依赖 `docker/Dockerfile` 中加入的 `flink-sql-connector-kafka-5.1.0-2.3.jar`。
5. 脚本中的 Kafka 地址为容器内地址 `kafka:29092`；宿主机工具使用 `localhost:9092`。
