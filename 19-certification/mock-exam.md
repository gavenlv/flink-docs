# 模拟试卷

> 所属章节：[第 19 章 认证与自测](README.md) ｜ 对应答案：[答案与解析（answers.md）](answers.md)
>
> 满分：**100 分** ｜ 建议用时：**120 分钟** ｜ 通过线：**80 分**

## 考试说明

1. 本试卷共 **31 题**，满分 **100 分**，覆盖第 01~18 章。
2. 单项选择题 15 题（每题 2 分，共 30 分）；多项选择题 5 题（每题 3 分，共 15 分）；判断题 5 题（每题 2 分，共 10 分）；简答题 3 题（每题 5 分，共 15 分）；场景设计题 2 题（每题 10 分，共 20 分）；实验题 1 题（10 分）。
3. 多项选择题评分规则：全部选对得 3 分；漏选且无错选得 1 分；错选或多选得 0 分。
4. 简答题、场景设计题、实验题按评分要点分步给分。
5. 建议闭卷完成客观题与简答题；实验题可上机操作，提前执行 `cd docker && docker compose up -d --build` 并确认 <http://localhost:8081> 可访问。
6. 每题题号后标注了对应章节，便于自评后回补薄弱环节。

| 题型 | 题号 | 分值 |
| --- | --- | --- |
| 单项选择题 | 第 1~15 题 | 30 分 |
| 多项选择题 | 第 16~20 题 | 15 分 |
| 判断题 | 第 21~25 题 | 10 分 |
| 简答题 | 第 26~28 题 | 15 分 |
| 场景设计题 | 第 29~30 题 | 20 分 |
| 实验题 | 第 31 题 | 10 分 |

---

## 一、单项选择题（共 15 题，每题 2 分，共 30 分）

**1.（第 01 章）** 关于 Apache Flink 的核心能力，下列说法正确的是：

A. Flink 只支持流处理，不支持批处理
B. Flink 以事件时间语义、状态管理与 Exactly-Once 容错为核心能力，并支持流批一体
C. Flink 的状态只能保存在 JobManager 内存中
D. Flink 只能使用处理时间，不支持事件时间

**2.（第 02 章）** 某 Flink 集群有 2 个 TaskManager，每个配置 `taskmanager.numberOfTaskSlots: 4`。一个作业所有算子并行度均为 4，且未禁用 Slot Sharing。该作业至少需要多少个 Slot 才能运行？

A. 1　　B. 2　　C. 4　　D. 8

**3.（第 02、04 章）** 对 `DataStream` 执行 `keyBy` 后，上下游之间的数据交换策略是：

A. Forward
B. Hash（按 key 分区）
C. Broadcast
D. Rebalance

**4.（第 05 章）** Flink SQL 流模式下，对动态表执行 `GROUP BY user_id` 聚合，下游可能收到的 changelog 行类型是：

A. 只有 `+I`
B. `+I`、`-U`、`+U`、`-D`
C. 只有 `+I` 和 `-D`
D. 只有 `+U`

**5.（第 06 章）** 某事件时间作业声明 `WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND`。当算子只收到一条事件时间为 `10:00:10` 的数据时，当前 Watermark 最多推进到：

A. `10:00:10`　　B. `10:00:05`　　C. `10:00:15`　　D. `10:00:00`

**6.（第 07 章）** 关于 Flink 2.x 的 StateBackend，下列说法正确的是：

A. HashMap StateBackend 将状态保存在 JVM 堆内存，适合状态规模较小的场景
B. EmbeddedRocksDB StateBackend 将状态保存在 JVM 堆内存，不支持增量 Checkpoint
C. ForSt 只能用于批作业，不能用于流作业
D. 状态后端只能在 `config.yaml` 中修改，SQL 会话中无法通过 `SET` 设置

**7.（第 08 章）** 关于 Checkpoint 与 Savepoint，下列说法正确的是：

A. Checkpoint 由用户手动触发，Savepoint 由系统周期性触发
B. Savepoint 格式与 Checkpoint 完全相同，恢复时不能调整并行度
C. Savepoint 由用户主动触发、格式稳定，常用于作业升级、扩缩容与版本迁移
D. Checkpoint 在作业取消后一定保留

**8.（第 08 章）** 某作业因严重反压导致 Checkpoint 长时间卡在 Barrier 对齐阶段。下列最直接有效的优化是：

A. 关闭 Checkpoint
B. 开启 Unaligned Checkpoint
C. 将并行度直接调到 1000
D. 将状态后端改为 HashMap

**9.（第 09 章）** 需要把订单流与随时间变化、带主键和版本时间的用户维表关联，并取订单事件时间对应的维表版本，应使用：

A. Regular Join
B. Interval Join
C. Temporal Join（`FOR SYSTEM_TIME AS OF`）
D. 对静态维表做 Lookup Join

**10.（第 10 章）** 使用 Kafka Sink 实现端到端 Exactly-Once，下列哪项是必须满足的前提？

A. 必须使用 Kafka 事务且作业开启 Checkpoint，同时事务超时时间不超过 Broker 的 `transaction.max.timeout.ms`
B. 只要设置 `sink.delivery-guarantee = 'exactly-once'` 即可，无需开启 Checkpoint
C. Kafka 主题必须是单分区
D. 必须开启 Kafka 消费者的自动提交

**11.（第 11 章）** 在 CEP Pattern API 中，希望两个匹配事件之间允许出现不满足条件的事件（非严格连续），应使用：

A. `next()`　　B. `followedBy()`　　C. `notNext()`　　D. `within()`

**12.（第 12 章）** 在 Flink SQL 中开启 `table.exec.mini-batch.enabled = true` 的主要作用是：

A. 将流作业转换为批作业
B. 在算子内部缓存一小批数据后再处理，减少状态访问次数、提升吞吐，但会增加处理延迟
C. 自动消除数据倾斜
D. 关闭 Checkpoint 以降低开销

**13.（第 14 章）** 关于 Flink 2.x 的部署模式，下列说法正确的是：

A. 仍支持 Per-Job 模式，且是生产推荐模式
B. 已移除 Per-Job 模式，只保留 Session 模式与 Application 模式
C. 只支持 Session 模式
D. Application 模式下 `main()` 方法在客户端执行，JobManager 不运行用户代码

**14.（第 15 章）** 为 Flink 作业配置访问启用了 SASL 认证的 Kafka，下列做法最合适的是：

A. 在 SQL DDL 中明文写死用户名密码并提交到 Git 仓库
B. 通过安全的配置与密钥管理注入凭证，并在连接器配置中设置 `properties.security.protocol`、SASL 机制等参数
C. 关闭 Kafka 的认证以简化配置
D. 将密码打印到日志中便于排查

**15.（第 17 章）** 关于 Flink 网络栈的信用制流控（Credit-based Flow Control），下列说法正确的是：

A. 下游 Task 只在有可用缓冲空间时向上游发放 Credit，上游按 Credit 发送数据，避免下游被压垮
B. 上游无限制发送数据，依赖 TCP 丢包重传控制流量
C. Credit 机制只在批模式下生效
D. Credit 机制用于替代 Checkpoint Barrier

---

## 二、多项选择题（共 5 题，每题 3 分，共 15 分）

> 评分规则：全部选对得 3 分；漏选且无错选得 1 分；错选或多选得 0 分。

**16.（第 02、03 章）** 关于本地实验环境与 Flink 集群，下列说法正确的有：

A. 容器内的 Flink 作业访问同一 Docker 网络中的 Kafka 应使用 `kafka:29092`
B. 宿主机上的 Kafka 工具访问 Kafka 使用 `localhost:9092`
C. `taskmanager.numberOfTaskSlots: 4` 表示该 TaskManager 提供 4 个 Task Slot
D. Flink Web UI 默认端口是 8081
E. SQL 中 `print` 连接器的输出写在 JobManager 日志中

**17.（第 06 章）** 关于 Watermark 与窗口，下列说法正确的有：

A. Watermark 表示事件时间小于等于该值的所有数据预期已经到达
B. 事件时间窗口在 Watermark 越过窗口结束时间后触发
C. `withIdleness` 用于避免空闲分区拖住整个作业的 Watermark
D. 设置 Allowed Lateness 后，窗口触发后迟到的数据在允许范围内仍会被接收并再次触发计算
E. 事件时间窗口的触发只取决于系统时钟（Processing Time）

**18.（第 07 章）** 关于状态管理，下列说法正确的有：

A. Keyed State 只能在 `keyBy` 之后的算子上使用，每个 key 维护一份状态
B. Operator State 与 key 无关，常用于 Source / Sink 保存偏移量等
C. Broadcast State 在广播规则流时，每个并行实例都保存一份完整规则副本
D. State TTL 可用于控制状态过期，避免 key 基数增长导致状态无限膨胀
E. 作业运行期间可以通过 SQL 的 `SET` 语句随时切换 StateBackend 且无需重启作业

**19.（第 09 章）** 关于 Flink SQL 的 Join 与去重，下列说法正确的有：

A. Regular Join 会保留两侧输入的状态，流模式下状态可能随输入持续增长
B. Interval Join 要求两侧都有事件时间，并通过时间区间约束匹配范围
C. Lookup Join 适合关联外部维表（如 JDBC / HBase），通常不需要把维表全量缓存在状态中
D. `ROW_NUMBER() OVER (PARTITION BY key ORDER BY update_time DESC)` 取 `rn = 1` 可实现按 key 取最新一条去重
E. 在流模式下，全局 `ORDER BY` 与任意 `LIMIT` 不会带来状态问题

**20.（第 13、18 章）** 关于监控指标与生产实践，下列说法正确的有：

A. `flink_taskmanager_job_task_busyTimeMsPerSecond` 接近 1000 说明该 Subtask 几乎一直处于忙碌状态
B. `flink_jobmanager_job_lastCheckpointDuration` 可用于观察 Checkpoint 耗时是否持续增长
C. `flink_taskmanager_job_task_operator_numRecordsInPerSecond` 可用于观察算子吞吐
D. Grafana 预置面板 **Flink Labs Overview** 通过 Prometheus 采集 Flink Metrics
E. 只要 Checkpoint 成功，就说明作业没有反压

---

## 三、判断题（共 5 题，每题 2 分，共 10 分）

> 正确写“正确”，错误写“错误”。

**21.（第 05 章）** Flink SQL 中 `CREATE TABLE` 定义的动态表在流模式下会随输入持续更新，查询结果是连续查询不断产生的结果流。（　　）

**22.（第 08 章）** Kafka Sink 的 Exactly-Once 通过两阶段提交实现：Checkpoint 期间预提交事务，Checkpoint 完成后再正式提交事务。（　　）

**23.（第 16 章）** Web UI 中某个算子的 `backPressuredTimeMsPerSecond` 很高，说明该算子自身处理能力不足，是反压的根源。（　　）

**24.（第 12 章）** 两阶段聚合（LocalAggregate + GlobalAggregate）通过先在本地预聚合、再全局聚合，可以缓解 `COUNT(DISTINCT)` 等场景的热点问题。（　　）

**25.（第 18 章）** 实时数仓中，DWS 层通常存放最细粒度的原始数据，ADS 层通常存放贴源数据。（　　）

---

## 四、简答题（共 3 题，每题 5 分，共 15 分）

**26.（第 06 章）** 简述事件时间窗口从数据进入到输出结果的完整过程，并说明 Watermark、窗口触发条件与 Allowed Lateness 的作用。（5 分）

**27.（第 08 章）** 简述 Flink Checkpoint 的基本流程，并说明它如何保证 Exactly-Once。（5 分）

**28.（第 12 章）** 某 Flink SQL 作业持续出现反压，请给出至少 5 种排查与调优手段。（5 分）

---

## 五、场景设计题（共 2 题，每题 10 分，共 20 分）

**29.（第 18 章）** 设计“电商实时订单分析平台”。（10 分）

需求：

- Kafka 主题 `ods_orders` 接收订单 JSON，字段：`order_id`、`user_id`、`category`、`amount`、`status`、`order_time`。
- 过滤无效订单（只保留 `status = 'PAID'` 且 `amount > 0` 且 `user_id` 非空），每 10 秒滚动窗口按品类统计订单数与 GMV。
- 结果写入 Kafka 主题供实时大屏消费，要求端到端 Exactly-Once、支持作业升级与扩缩容、可监控。

请回答：

（1）描述 ODS → DWD → DWS → ADS 的分层与数据流。（3 分）

（2）写出关键 Flink SQL 要点：Kafka 源表（含 Watermark）、DWD 过滤、窗口聚合、Kafka Sink 配置。（4 分）

（3）说明端到端 Exactly-Once 与 Savepoint 运维方案。（2 分）

（4）列出至少 3 个监控指标及对应告警思路。（1 分）

**30.（第 16 章）** 故障排查：某生产作业 `Kafka Source → 10 秒窗口聚合 → Kafka Sink`，已开启 Checkpoint（间隔 10 分钟）。最近出现：Checkpoint 频繁超时失败、下游数据延迟增大、TaskManager 频繁重启并伴随 OOM。请给出系统的排查思路与处理措施。（10 分）

要求：从以下五个方面作答，每个方面 2 分：

（1）信息收集与现象确认；
（2）反压与瓶颈定位；
（3）内存与 OOM 分析；
（4）Checkpoint 与状态分析；
（5）修复措施与验证。

---

## 六、实验题（共 1 题，10 分）

**31.（第 08、18 章）** 综合实验：请在本地 Docker 环境完成以下操作。（10 分）

（1）启动 Flink 集群并创建 `ods_orders` 主题（3 分区）。（2 分）

（2）运行 `sql-labs/18-production-practice/01-ecommerce-realtime.sql`。（2 分）

（3）生产至少 2 条测试消息（`order_time` 递增），验证 10 秒窗口按品类输出订单数与 GMV。（2 分）

（4）触发 Savepoint、停止作业，并说明如何从该 Savepoint 恢复 SQL 作业。（2 分）

（5）写出你在 Prometheus / Grafana 中观察到的至少 2 个指标名称。（2 分）
