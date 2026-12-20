# 第 11 章 复杂事件处理 CEP

> 所属阶段：阶段三 · 生产实战 ｜ 难度：⭐⭐⭐ ｜ 前置章节：[第 04 章 DataStream API 基础](../04-datastream-basics/README.md)、[第 06 章 时间语义、Watermark 与窗口](../06-time-watermark/README.md)

## 学习目标

学完本章，你将能够：

- 理解 CEP 的适用场景，以及它与窗口聚合的本质区别
- 掌握 Pattern API：`begin`、`next`、`followedBy`、`followedByAny`、`where`、量词与 `within`
- 掌握 `AfterMatchSkipStrategy` 五种匹配策略，并解释重复告警的原因与治理方式
- 掌握超时处理：`PatternTimeoutFunction` 与 `OutputTag` Side Output
- 掌握 SQL `MATCH_RECOGNIZE` 语法并实现“连续 3 笔大额交易”检测
- 说清 Java CEP 的 `followedBy` 宽松连续与 SQL `MATCH_RECOGNIZE` 默认严格连续的差异
- 排查 CEP 无输出、重复告警、状态膨胀等常见问题

## 本章导读

很多业务问题关心的不是“某段时间内有多少条数据”，而是“**事件是否按某种顺序发生**”：同一用户是否在 1 分钟内连续出现 3 笔大额交易、设备是否出现“高温 → 告警 → 停机”的序列、用户是否走了“浏览 → 加购 → 下单 → 取消”的异常路径。这类“在事件流中识别模式”的需求，就是复杂事件处理（Complex Event Processing，CEP）。

Flink 提供两套 CEP 能力：**DataStream CEP 库**（`flink-cep`，基于 Pattern API）与 **SQL `MATCH_RECOGNIZE`**（声明式，批流通用）。本章以“同一用户 1 分钟内连续 3 笔大额交易触发风控告警”为主线，同时用 Java 与 SQL 实现，并重点对比两者在连续性语义上的差异。

```mermaid
flowchart LR
    Src["交易事件流<br/>Transaction"] --> Key["keyBy(user)<br/>按用户分区"]
    Key --> NFA["CEP 引擎<br/>Pattern 编译为 NFA"]
    NFA --> Match["匹配成功<br/>PatternSelectFunction"]
    NFA --> Timeout["within 超时<br/>PatternTimeoutFunction"]
    Match --> Alert["风控告警流"]
    Timeout --> Side["Side Output<br/>超时部分匹配"]
```

## 核心概念

### 1. CEP 与窗口聚合的区别

| 维度 | 窗口聚合 | CEP |
| --- | --- | --- |
| 关注点 | 一段时间内的统计值（COUNT、SUM） | 事件序列是否满足指定模式 |
| 输出 | 每个窗口一个聚合结果 | 匹配到的一组事件（或基于它计算的告警） |
| 时间约束 | 窗口大小、滑动步长 | `within` 限定整个匹配的时间跨度 |
| 典型场景 | 每分钟订单量、UV 统计 | 风控规则、用户行为序列、设备故障链路、运维告警 |

CEP 不替代窗口，而是补充：窗口回答“多少”，CEP 回答“先后顺序与组合”。

![CEP 模式匹配：发现连续大额交易（动图）](../assets/animations/cep-pattern.gif)

> **动图演示**：事件流依次进入 NFA 匹配器，只有满足 `金额 > 1000` 的事件才会填入 `A → B → C` 槽位；不匹配的事件被自动跳过；三笔大额交易在 `within 1 分钟` 内凑齐后触发匹配成功并输出告警。

### 2. Pattern API 速览

以下代码来自实验 [CepFraudJob.java](../java-labs/src/main/java/com/flinkdocs/ch11/CepFraudJob.java)：同一用户 1 分钟内连续（允许中间穿插非大额事件）3 笔金额大于 1000 的交易。

```java
SimpleCondition<Transaction> large = new SimpleCondition<Transaction>() {
    @Override
    public boolean filter(Transaction tx) {
        return tx.amount > 1000;
    }
};

Pattern<Transaction, ?> pattern = Pattern.<Transaction>begin("first")
        .where(large)
        .followedBy("second").where(large)
        .followedBy("third").where(large)
        .within(Duration.ofMinutes(1));

// CEP 基于事件时间工作：先提取事件时间戳并生成 Watermark
DataStream<Transaction> timed = transactions.assignTimestampsAndWatermarks(
        WatermarkStrategy.<Transaction>forMonotonousTimestamps()
                .withTimestampAssigner((tx, recordTimestamp) -> tx.timestamp));

PatternStream<Transaction> patternStream = CEP.pattern(
        timed.keyBy(tx -> tx.user), pattern);

DataStream<String> alerts = patternStream.select(
        (Map<String, List<Transaction>> matched) -> {
            // matched 的 key 是模式名 first / second / third
            List<Transaction> all = new ArrayList<>();
            all.addAll(matched.get("first"));
            all.addAll(matched.get("second"));
            all.addAll(matched.get("third"));
            return "匹配到 " + all.size() + " 笔交易";
        });
```

常用 API：

| API | 作用 |
| --- | --- |
| `begin("name")` | 定义模式的第一个事件 |
| `next("name")` | 严格连续：两个事件之间不允许出现其他事件 |
| `followedBy("name")` | 宽松连续：允许中间存在不满足条件的事件 |
| `followedByAny("name")` | 非确定宽松连续：同一事件可以参与多个匹配，可能产生更多结果 |
| `where(condition)` | 事件过滤条件，可链式调用 `and(...)` / `or(...)` |
| `oneOrMore()` | 量词：1 次或多次 |
| `times(n)` / `times(n, m)` | 量词：恰好 n 次 / n 到 m 次 |
| `optional()` | 量词：0 次或 1 次 |
| `greedy()` | 贪婪匹配，循环模式尽可能多匹配；常与 `until(condition)` 配合限定终止条件 |
| `within(Duration)` | 整个匹配的时间跨度上限（事件时间） |

`where` 的条件可以是 `SimpleCondition`（单事件判断）或 `IterativeCondition`（可访问已匹配的上下文事件）。

### 3. 连续性语义：next、followedBy、followedByAny

假设同一用户的事件序列为 `e1(1500)`、`e2(200)`、`e3(2200)`、`e4(3000)`，模式为 `A → B → C`，条件均为 `amount > 1000`：

| 连续性 | 匹配结果 | 说明 |
| --- | --- | --- |
| `next`（严格连续） | 无匹配 | `e1` 之后紧邻的 `e2` 不满足条件，严格连续被打破 |
| `followedBy`（宽松连续） | `(e1, e3, e4)` | 跳过不满足条件的 `e2`，取第一个满足条件的事件 |
| `followedByAny`（非确定宽松连续） | 可能出现更多组合 | 同一事件可参与不同匹配，结果数量与状态开销更大 |

> 本章实验中，alice 的数据正是 `1500、200、2200、3000`：Java CEP 使用 `followedBy`，因此匹配 `tx-1、tx-3、tx-4`（总金额 6700.00）；而 SQL 实验使用严格连续的 `PATTERN (A B C)`，匹配的是相邻的 `tx-1、tx-2、tx-3`（总金额 4900.00）。

### 4. 匹配策略 AfterMatchSkipStrategy

当一个匹配完成后，Flink 需要决定从哪个事件开始寻找下一个匹配。默认策略 `NO_SKIP` 会保留所有可能的重叠匹配，这在风控告警中容易造成“同一笔风险重复告警”。

| 策略 | 行为 | 适用场景 |
| --- | --- | --- |
| `noSkip()`（默认） | 输出所有可能的匹配，允许重叠 | 需要枚举所有组合 |
| `skipToNext()` | 从匹配的第一个事件的下一个事件重新开始 | 减少重叠告警 |
| `skipPastLastRow()` | 跳过整个匹配，从最后一个匹配事件之后开始 | 风控告警去重（推荐） |
| `skipToFirst("patternName")` | 丢弃在指定模式变量第一个事件之前开始的部分匹配 | 精细控制 |
| `skipToLast("patternName")` | 丢弃在指定模式变量最后一个事件之前开始的部分匹配 | 精细控制 |

使用方式：

```java
Pattern<Transaction, ?> pattern = Pattern
        .<Transaction>begin("first", AfterMatchSkipStrategy.skipPastLastRow())
        .where(large)
        .followedBy("second").where(large)
        .followedBy("third").where(large)
        .within(Duration.ofMinutes(1));
```

### 5. 超时处理

`within` 限定了整个匹配允许的时间跨度。若 Watermark 已越过部分匹配的截止时间而匹配仍未完成，该部分匹配就会超时：

- 只使用 `select(PatternSelectFunction)` 时，超时的部分匹配会被丢弃；
- 使用 `select(OutputTag, PatternTimeoutFunction, PatternSelectFunction)` 时，超时的部分匹配会输出到 Side Output，便于记录“未完成的疑似风险”。

```java
OutputTag<String> timedOutTag = new OutputTag<String>("timed-out") {};

SingleOutputStreamOperator<String> matched = patternStream.select(
        timedOutTag,
        new PatternTimeoutFunction<Transaction, String>() {
            @Override
            public String timeout(Map<String, List<Transaction>> pattern, long timeoutTimestamp) {
                return "超时部分匹配: " + pattern.keySet() + "，超时时间=" + timeoutTimestamp;
            }
        },
        new PatternSelectFunction<Transaction, String>() {
            @Override
            public String select(Map<String, List<Transaction>> pattern) {
                return "匹配成功: " + pattern.keySet();
            }
        });

DataStream<String> timedOut = matched.getSideOutput(timedOutTag);
```

超时判断依赖**事件时间与 Watermark 推进**；没有 `within` 就不会产生超时事件。

### 6. SQL `MATCH_RECOGNIZE`

SQL 侧用 `MATCH_RECOGNIZE` 在查询中直接声明模式，实验脚本 [01-match-recognize.sql](../sql-labs/11-cep/01-match-recognize.sql) 的核心语句：

```sql
SELECT *
FROM transactions
MATCH_RECOGNIZE (
    PARTITION BY user_id
    ORDER BY tx_time
    MEASURES
        FIRST(tx_time) AS start_time,
        LAST(tx_time)  AS end_time,
        COUNT(*)       AS tx_cnt,
        SUM(amount)    AS total_amt
    ONE ROW PER MATCH
    PATTERN (A B C)
    DEFINE
        A AS amount > 1000,
        B AS amount > 1000,
        C AS amount > 1000
);
```

子句说明：

| 子句 | 作用 |
| --- | --- |
| `PARTITION BY` | 按 key 分区匹配（类似 `keyBy`）；省略时全局为一个分区 |
| `ORDER BY` | 定义匹配顺序；流模式下通常按事件时间字段排序 |
| `MEASURES` | 定义输出列，可使用 `FIRST` / `LAST` / `COUNT` / `SUM` 等 |
| `ONE ROW PER MATCH` | 每个匹配输出一行（默认行为） |
| `PATTERN` | 模式序列与量词，如 `(A B C)`、`(A+ B)` |
| `DEFINE` | 每个模式变量的条件 |
| `WITHIN` | 限制整个匹配的时间跨度，例如 `WITHIN INTERVAL '1' MINUTE`（流模式） |

关键差异：**SQL 标准的 `PATTERN (A B C)` 默认是严格连续的**，`A`、`B`、`C` 必须对应按 `ORDER BY` 排序后相邻的行；而 Java CEP 的 `followedBy` 是宽松连续，允许中间穿插不匹配的事件。本实验中，SQL 脚本是批模式固定数据，因此没有写 `WITHIN`；在流模式下，需要为输入表声明事件时间与 Watermark，并按事件时间 `ORDER BY`，`WITHIN` 才生效。

### 7. Java CEP 与 SQL `MATCH_RECOGNIZE` 对比

| 维度 | Java CEP（DataStream） | SQL `MATCH_RECOGNIZE` |
| --- | --- | --- |
| 默认连续性 | `followedBy` 宽松连续（`next` 才是严格连续） | `PATTERN (A B C)` 严格连续 |
| 输入要求 | `KeyedStream` + 时间戳与 Watermark | 表；流模式需时间属性与 Watermark |
| 超时处理 | `within` + `PatternTimeoutFunction` + Side Output | `WITHIN` 限制匹配跨度；超时行处理能力有限 |
| 表达能力 | 高：复杂条件、量词、匹配策略、旁路输出 | 声明式、简洁，适合 SQL 团队与批流统一 |
| 输出形式 | `PatternSelectFunction` 自定义 | `MEASURES` + `ONE ROW PER MATCH` |
| 批处理 | 需自行模拟或使用有界流 | 原生支持批模式 |

## 原理深入

### 1. Pattern 编译为 NFA

Flink CEP 把 `Pattern` 编译成非确定有限自动机（NFA）：每个模式变量对应一个状态，条件对应状态转移的守卫条件，量词对应循环转移，`within` 对应超时定时。每个 key 维护独立的 NFA 实例与已匹配事件缓存，这些状态保存在 Keyed State 中，随 Checkpoint 一起持久化。

```mermaid
flowchart LR
    S0["状态 0：等待 first"] -->|"事件满足 first"| S1["状态 1：等待 second"]
    S1 -->|"followedBy：忽略不匹配事件后满足 second"| S2["状态 2：等待 third"]
    S2 -->|"事件满足 third：输出匹配"| S3["匹配完成"]
    S1 -.->|"watermark 超过 within 截止时间"| TO["超时：输出或丢弃部分匹配"]
    S2 -.->|"watermark 超过 within 截止时间"| TO
```

事件到来时，CEP 会根据条件尝试多条转移路径：满足条件时走 TAKE 转移，宽松连续（`followedBy` / `followedByAny`）允许走 IGNORE 转移跳过当前事件。`followedByAny` 会同时保留多种可能的路径，因此匹配结果更多、状态与计算开销也更大。

### 2. within、Watermark 与超时

- `within` 从匹配的**第一个事件的时间戳**开始计时，若在截止时间前未能完成整个模式，则部分匹配超时；
- 超时由 Watermark 推进触发：当 Watermark 超过 `第一个事件时间戳 + within` 时，对应的部分匹配被判定为超时；
- 本实验数据的时间戳为 1000、2000、3000、4000 毫秒，`within` 为 1 分钟（60000 毫秒），因此 `tx-1` 到 `tx-4` 的跨度远小于限制；有界数据源在结束时发出最大 Watermark，可用于触发所有挂起的超时；
- 如果事件到达时其时间戳已落后于 Watermark 超过 `within` 允许的范围，这类迟到事件可能不再参与匹配，需要结合 Watermark 乱序容忍度与业务时效评估。

### 3. 状态与性能

CEP 是典型的状态算子，状态规模主要受以下因素影响：

- **key 基数**：按用户、设备等维度分区，key 越多状态总量越大；
- **`within` 长度**：窗口越长，需要保留的候选事件与部分匹配越多；
- **模式复杂度**：模式越长、量词循环越多、使用 `followedByAny` / `greedy` 越多，状态与匹配数量增长越快；
- **匹配策略**：`NO_SKIP` 会保留更多重叠匹配，`skipPastLastRow` 能显著减少重复结果。

生产环境建议：尽量缩短 `within`、避免无界 `oneOrMore()`、为告警类场景配置去重策略，并关注 Checkpoint 大小与状态后端选择（大状态可参考第 07、08 章的 RocksDB / ForSt）。

## 动手实验

以下命令默认在仓库 `docker/` 目录执行（Java 本地运行在 `java-labs/` 目录执行）。若尚未启动环境，先执行 `docker compose up -d --build`。

### 实验 1：SQL `MATCH_RECOGNIZE` 检测连续大额交易

**目的**：用批模式固定数据演示 `MATCH_RECOGNIZE`，观察严格连续语义下的匹配结果。

```bash
cd docker
docker compose exec -T jobmanager ./bin/sql-client.sh -f /opt/sql-labs/11-cep/01-match-recognize.sql
```

脚本：[01-match-recognize.sql](../sql-labs/11-cep/01-match-recognize.sql)。数据集包含：

| 用户 | 交易（时间顺序） |
| --- | --- |
| alice | `tx-1` 1500（10:00:00）、`tx-2` 1200（10:00:10）、`tx-3` 2200（10:00:20）、`tx-4` 3000（10:00:30） |
| bob | `tx-5` 500、`tx-6` 600、`tx-7` 700，均不大于 1000 |

预期结果：只有 alice 的前 3 笔相邻交易构成匹配，输出 1 行（时间戳显示格式以 SQL Client 为准）：

```text
+---------+---------------------+---------------------+--------+-----------+
| user_id |          start_time |            end_time | tx_cnt | total_amt |
+---------+---------------------+---------------------+--------+-----------+
|   alice | 2026-01-01 10:00:00 | 2026-01-01 10:00:20 |      3 |   4900.00 |
+---------+---------------------+---------------------+--------+-----------+
```

解释：`PATTERN (A B C)` 严格连续，`tx-1`、`tx-2`、`tx-3` 恰好相邻且都大于 1000，因此匹配成功，金额合计 1500 + 1200 + 2200 = 4900.00；匹配结束后从 `tx-4` 之后继续，剩余事件不足 3 笔，不再产生匹配；bob 没有满足条件的交易。

### 实验 2：Java CEP 连续 3 笔大额交易风控告警

**目的**：使用 Pattern API 的 `followedBy` 宽松连续与 `within`，实现 1 分钟内连续 3 笔大额交易告警。

代码：[CepFraudJob.java](../java-labs/src/main/java/com/flinkdocs/ch11/CepFraudJob.java)、事件类 [Transaction.java](../java-labs/src/main/java/com/flinkdocs/ch11/Transaction.java)。

```bash
cd java-labs
mvn -q compile exec:exec -Dexec.mainClass=com.flinkdocs.ch11.CepFraudJob
```

预期输出（并行度为 1，只有 alice 触发一条告警）：

```text
fraud-alert> 风控告警: 用户 alice 在 1 分钟内连续 3 笔大额交易，总金额 6700.00，首笔=tx-1
```

解释：alice 的事件为 `tx-1`(1500)、`tx-2`(200)、`tx-3`(2200)、`tx-4`(3000)。`followedBy` 允许跳过不满足条件的 `tx-2`，因此匹配 `tx-1 → tx-3 → tx-4`，总金额 1500 + 2200 + 3000 = 6700.00，时间跨度为 3 秒，小于 1 分钟；bob 的 3 笔金额都小于 1000，不触发告警。

> 与实验 1 对比：同一批“大额交易”语义下，SQL 输出 4900.00（`tx-1, tx-2, tx-3`），Java 输出 6700.00（`tx-1, tx-3, tx-4`）。这不是 bug，而是严格连续与宽松连续的语义差异。

### 实验 3：运行 CEP 单元测试

**目的**：通过本地 MiniCluster 测试验证 CEP 逻辑，不依赖 Docker 集群。

```bash
cd java-labs
mvn -q test -Dtest=CepFraudJobTest
```

测试类：[CepFraudJobTest.java](../java-labs/src/test/java/com/flinkdocs/ch11/CepFraudJobTest.java)。预期 `BUILD SUCCESS`，测试断言告警数量为 1、内容包含 `alice` 与 `6700.00`。

### 实验 4：动手改一改（严格连续与匹配策略）

**练习 A：把 `followedBy` 改为 `next`**

将 `CepFraudJob` 中三处 `followedBy` 改为 `next` 后重新运行：

```bash
cd java-labs
mvn -q compile exec:exec -Dexec.mainClass=com.flinkdocs.ch11.CepFraudJob
```

预期不再输出任何告警：`tx-1` 之后紧邻的是 `tx-2`（金额 200，不满足条件），严格连续被打破，alice 无法完成匹配。

**练习 B：追加第 4 笔大额交易并切换匹配策略**

在 `CepFraudJob` 的输入数据中为 alice 追加一条 `new Transaction("tx-8", "alice", 1800.0, 5_000L)`：

- 保持默认 `NO_SKIP`：会输出 2 条告警，分别为 `(tx-1, tx-3, tx-4)` 与 `(tx-3, tx-4, tx-8)`，存在重叠；
- 在 `begin` 中传入 `AfterMatchSkipStrategy.skipPastLastRow()`：只输出 1 条告警，匹配结束后跳过整个匹配，从 `tx-8` 之后继续，不再重叠。

> 修改输入数据后 `CepFraudJobTest` 的断言（期望 1 条告警）会失败，这是预期现象；观察控制台输出后可将代码恢复，或同步调整测试。

**练习 C：观察超时输出（可选）**

把 `within(Duration.ofMinutes(1))` 改为 `Duration.ofMillis(500)`，并按“核心概念 · 超时处理”中的写法使用 `select(timedOutTag, timeoutFn, selectFn)`，再运行作业。由于 `tx-1` 到 `tx-4` 的时间跨度为 3000 毫秒，超过 500 毫秒，alice 的模式无法在时限内完成，匹配结果为空，超时部分匹配会进入 `timedOutTag` 对应的 Side Output。

## 最佳实践 / 进阶技巧

- **先明确业务语义再选 API**：需要“中间可以穿插其他事件”就用 `followedBy`，需要“严格相邻”就用 `next`；SQL 的 `PATTERN (A B C)` 默认严格连续，移植 Java 逻辑时务必核对结果差异。
- **告警场景配置去重策略**：风控告警通常使用 `AfterMatchSkipStrategy.skipPastLastRow()`，避免同一风险重复通知；需要枚举所有组合时才使用默认 `NO_SKIP`。
- **`within` 取业务最小必要值**：既符合业务时效，也能控制状态规模与 Checkpoint 大小。
- **始终使用事件时间**：为流分配时间戳与 Watermark，并根据乱序程度设置合理的水印策略；处理时间无法保证跨故障恢复后的一致性。
- **为超时设计旁路输出**：超时的部分匹配往往代表“疑似但证据不足”，输出到 Side Output 可用于人工审核或补充规则，而不是直接丢弃。
- **谨慎使用 `followedByAny` 与贪婪量词**：它们会显著增加匹配数量与状态开销；`oneOrMore()` 建议配合 `until(...)` 限定终止条件。
- **控制 key 基数与并行度**：按用户/设备等业务维度 `keyBy`，避免把全部事件放到同一个 key 导致热点；同时监控 CEP 算子的状态大小。
- **单元测试覆盖语义边界**：像 `CepFraudJobTest` 一样用固定数据与 MiniCluster 验证“刚好满足”“被中间事件打断”“超时”等边界场景。

## 常见坑与排查

| 现象 | 原因与处理 |
| --- | --- |
| SQL 与 Java 对同一批数据输出不同金额 | SQL `PATTERN (A B C)` 默认严格连续，Java `followedBy` 是宽松连续；本实验中 SQL 匹配 `tx-1, tx-2, tx-3`（4900.00），Java 匹配 `tx-1, tx-3, tx-4`（6700.00） |
| CEP 作业没有任何输出 | 检查是否 `keyBy`、`where` 条件是否过严、`within` 是否过短、是否分配时间戳与 Watermark、事件时间是否超出 `within` 范围 |
| 超时 Side Output 没有数据 | 未设置 `within`；未通过带 `OutputTag` 的 `select` 注册超时函数；Watermark 未推进（无事件时间、分区空闲或数据量太少） |
| 同一风险重复告警 | 默认匹配策略 `NO_SKIP` 会输出重叠匹配；改用 `skipPastLastRow()` 或 `skipToNext()`，或在告警下游去重 |
| 状态膨胀、Checkpoint 变大甚至 OOM | `within` 过长、`followedByAny` / `greedy` 组合爆炸、key 基数高；缩短 `within`、配置匹配策略、使用 RocksDB / ForSt 并监控状态大小 |
| 编译报 `CEP.pattern` 参数类型不匹配 | `CEP.pattern` 的第一个参数必须是 `KeyedStream`，需要先调用 `keyBy(...)` |
| 批模式 SQL 能匹配，流模式 SQL 不输出 | 流模式依赖时间属性与 Watermark，`ORDER BY` 需按事件时间排序，且 `WITHIN` 只在流模式生效；检查表定义是否声明了 `WATERMARK` |
| SQL 中 `VALUES` 类型不一致或比较异常 | 显式 `CAST(... AS DECIMAL(10,2))` 统一金额类型，避免隐式转换导致比较结果不符合预期 |
| 迟到事件没有参与匹配 | 事件时间已落后于 Watermark；检查乱序程度并调整 Watermark 策略或 `within` |
| `MATCH_RECOGNIZE` 语法报错 | 核对子句顺序：`PARTITION BY`、`ORDER BY`、`MEASURES`、`ONE ROW PER MATCH`、`PATTERN`、`DEFINE`，以及各子句之间的逗号 |

## 本章小结

- CEP 关注事件序列模式，回答“是否按某种顺序发生”，与关注统计值的窗口聚合互补。
- Java CEP 通过 `Pattern` 定义模式：`begin`、`next`（严格连续）、`followedBy`（宽松连续）、`followedByAny`（非确定宽松连续）、`where`、量词与 `within`；通过 `CEP.pattern(keyedStream, pattern)` 接入，并用 `PatternSelectFunction` 输出匹配结果。
- 匹配策略决定重叠匹配如何处理：默认 `NO_SKIP`，风控告警推荐 `skipPastLastRow()`；`PatternTimeoutFunction` 与 `OutputTag` 可捕获超时部分匹配。
- CEP 基于事件时间与 Watermark 工作：Watermark 推进触发 `within` 超时与状态清理，超时或迟到行为都与水印密切相关。
- SQL `MATCH_RECOGNIZE` 用 `PARTITION BY`、`ORDER BY`、`MEASURES`、`PATTERN`、`DEFINE`、`WITHIN` 声明模式；`PATTERN (A B C)` 默认严格连续，与 Java `followedBy` 的宽松连续不同。
- 本实验：SQL 批模式输出 alice 的 `tx-1, tx-2, tx-3`（合计 4900.00）；Java CEP 输出 `tx-1, tx-3, tx-4`（合计 6700.00），并通过 `CepFraudJobTest` 验证。

## 自测题

1. **选择题**：希望两个匹配事件之间允许出现不满足条件的其他事件，应使用哪个 API？
   A. `next`　B. `followedBy`　C. `begin`　D. `where`

2. **选择题**：`AfterMatchSkipStrategy` 的默认策略是？
   A. `skipPastLastRow()`　B. `skipToNext()`　C. `noSkip()`　D. `skipToFirst("first")`

3. **简答题**：SQL 实验与 Java 实验中，alice 分别匹配了哪几笔交易？金额合计各是多少？为什么不同？

4. **简答题**：CEP 的超时处理如何实现？超时判断依赖什么机制推进？

5. **操作题**：写出 SQL `MATCH_RECOGNIZE` 的核心子句：按 `user_id` 分区、按 `tx_time` 排序、匹配连续 3 笔 `amount > 1000` 的交易，输出首末时间、交易笔数与总金额。

<details>
<summary>参考答案</summary>

1. **B**。`followedBy` 是宽松连续，允许中间存在不匹配的事件；`next` 是严格连续，两个匹配事件之间不能有其他事件。
2. **C**。默认策略是 `NO_SKIP`，会输出所有可能的匹配（允许重叠）；告警去重可使用 `skipPastLastRow()`。
3. SQL 实验使用 `PATTERN (A B C)` 严格连续，匹配 alice 相邻的 `tx-1`(1500)、`tx-2`(1200)、`tx-3`(2200)，合计 **4900.00**；Java 实验使用 `followedBy` 宽松连续，跳过金额为 200 的 `tx-2`，匹配 `tx-1`(1500)、`tx-3`(2200)、`tx-4`(3000)，合计 **6700.00**。差异来自两种 API 对“连续”的定义不同。
4. 通过 `within(...)` 限定整个匹配的时间跨度，并使用 `PatternStream.select(OutputTag, PatternTimeoutFunction, PatternSelectFunction)` 注册超时处理函数，超时的部分匹配输出到 `OutputTag` 对应的 Side Output（通过 `getSideOutput` 获取）。超时判断依赖事件时间与 Watermark 推进：Watermark 超过“第一个事件时间戳 + within”时，部分匹配被判定为超时。
5. 示例：

```sql
SELECT *
FROM transactions
MATCH_RECOGNIZE (
    PARTITION BY user_id
    ORDER BY tx_time
    MEASURES
        FIRST(tx_time) AS start_time,
        LAST(tx_time)  AS end_time,
        COUNT(*)       AS tx_cnt,
        SUM(amount)    AS total_amt
    ONE ROW PER MATCH
    PATTERN (A B C)
    DEFINE
        A AS amount > 1000,
        B AS amount > 1000,
        C AS amount > 1000
)
```

</details>

## 官方参考

- Flink 2.3 文档 · CEP 库：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/libs/cep/>
- Flink 2.3 文档 · SQL `MATCH_RECOGNIZE`：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/table/sql/queries/match_recognize/>
- Flink 2.3 文档 · 时间与 Watermark：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/concepts/time/>
- Flink 2.3 文档 · SQL 时间属性：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/table/concepts/time_attributes/>
- Flink 2.3 文档 · 大状态调优：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/ops/state/large_state_tuning/>
