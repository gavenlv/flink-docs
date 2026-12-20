# 第 06 章 时间语义、Watermark 与窗口

> 所属阶段：阶段二 · 核心能力 ｜ 难度：⭐⭐ ｜ 前置章节：[第 04 章 DataStream API 基础](../04-datastream-basics/README.md)、[第 05 章 Flink SQL 入门](../05-sql-basics/README.md)

## 学习目标

学完本章，你将能够：

- 区分事件时间、处理时间与摄入时间，说明乱序与迟到数据产生的原因
- 解释 Watermark 的含义、生成方式、传播规则、空闲分区处理与多并行度对齐
- 使用 `WatermarkStrategy` 与 SQL `WATERMARK` 声明事件时间属性
- 掌握滚动、滑动、会话、累积四类窗口，以及窗口 TVF 的写法
- 说明窗口触发条件、窗口生命周期、迟到数据处理方式
- 掌握 DataStream 侧 Trigger、Evictor、AllowedLateness 与 Side Output 的用途
- 使用 `KeyedProcessFunction` 注册、删除事件时间定时器并处理 `onTimer`

## 本章导读

流处理与批处理最大的区别在于：数据源源不断到达，没有“全部数据到齐”的时刻。要在无界流上做聚合、关联和超时判断，Flink 必须回答两个问题：**一条数据属于哪个时间范围**，以及**什么时候可以认为某个时间范围的数据已经到齐**。前者靠时间语义与窗口解决，后者靠 Watermark 解决。

理解 Watermark 是理解 Flink 的分水岭。很多线上问题——窗口迟迟不输出、结果比预期晚、某个分区空闲拖住整个作业、迟到数据被丢弃——根因都能追溯到 Watermark 的推进逻辑。本章先用 SQL 窗口 TVF 建立直观感受，再深入 DataStream 的 Watermark、窗口与定时器机制。

```mermaid
flowchart LR
    subgraph Sources["数据源（多分区）"]
        P1["分区 1<br/>事件时间乱序"]
        P2["分区 2<br/>事件时间乱序"]
    end
    subgraph Watermark["Watermark 生成与传播"]
        W1["WatermarkStrategy<br/>forBoundedOutOfOrderness(2s)"]
        W2["下游算子取各输入通道<br/>Watermark 最小值"]
    end
    subgraph Window["窗口计算"]
        A["窗口分配器<br/>Tumbling / Sliding / Session"]
        T["Trigger 触发<br/>Watermark >= window_end - 1"]
        O["聚合输出<br/>AggregateFunction + ProcessWindowFunction"]
    end
    P1 --> W1
    P2 --> W1
    W1 --> W2
    W2 --> A
    A --> T
    T --> O
```

## 一、三种时间语义

| 时间语义 | 时间来源 | 特点 | 典型场景 |
| --- | --- | --- | --- |
| 事件时间（Event Time） | 事件自身携带的时间戳，如订单创建时间、日志产生时间 | 结果可重放、可复现，能正确处理乱序，需要 Watermark 推进时间 | 实时统计、风控、对账、按业务时间开窗 |
| 处理时间（Processing Time） | 算子所在机器的系统时钟 | 实现简单、延迟低，但结果依赖机器时钟与处理速度，不可重放 | 监控指标、简单限流、对结果正确性要求不高的场景 |
| 摄入时间（Ingestion Time） | 数据进入 Flink Source 时的时间 | 介于两者之间，早期版本提供；Flink 1.12 起移除了 `TimeCharacteristic` 与独立的摄入时间 API | 历史概念，新版本中可视为 Source 处赋予的处理时间 |

> 在 Flink 2.3 中，DataStream API 不再通过 `env.setStreamTimeCharacteristic(...)` 设置时间语义，而是由是否调用 `assignTimestampsAndWatermarks(...)` 以及算子使用哪种时间服务决定；SQL 中则通过 `WATERMARK FOR` 声明事件时间列，或使用 `PROCTIME()` 生成处理时间列。

### 1. 事件时间与乱序

理想情况下，事件按时间戳递增到达；但网络延迟、多分区并行、上游重试都会造成乱序：时间戳为 4000 的事件可能在 11000 的事件之后才到达。如果每来一条数据就立即按当前时间计算，先到的 11000 已经触发了窗口，后到的 4000 就会被遗漏或算错。

事件时间处理的核心思想是：**用 Watermark 告诉算子“时间戳小于等于 T 的数据应该都已经到了”**。收到 Watermark 后，算子才可以安全地触发时间小于等于 T 的窗口，并清理对应状态。

## 二、Watermark 核心机制

### 1. Watermark 的定义

Watermark 是一个特殊的数据记录，携带一个时间戳 `t`，含义是“事件时间小于等于 `t` 的数据已经全部到达，后续不应再出现时间戳小于等于 `t` 的数据”。它是一个**单调递增**的进度信号：

- 上游产生的事件时间戳越大，Watermark 越可能推进；
- 下游收到多个输入通道的 Watermark 时，取**最小值**作为当前 Watermark；
- 如果某个通道长时间没有数据，它就不会推进 Watermark，从而拖住整个下游。

![Watermark 推进与滚动窗口触发（动图）](../assets/animations/watermark-window.gif)

> **动图演示**：事件按到达顺序进入（包含乱序事件），Watermark 随最大事件时间推进；当 Watermark 越过窗口结束时间时，窗口立即触发并输出结果。可对照下方“生成方式”理解 `Watermark = 最大事件时间 − 延迟`。

### 2. 生成方式

DataStream 中通过 `WatermarkStrategy` 指定生成策略，并通过 `withTimestampAssigner` 从记录中提取事件时间：

```java
WatermarkStrategy<UserEvent> strategy = WatermarkStrategy
        .<UserEvent>forBoundedOutOfOrderness(Duration.ofSeconds(2))
        .withTimestampAssigner((event, recordTimestamp) -> event.timestamp)
        .withIdleness(Duration.ofSeconds(10));

DataStream<UserEvent> withTs = events.assignTimestampsAndWatermarks(strategy);
```

| 策略 | 含义 | 适用场景 |
| --- | --- | --- |
| `WatermarkStrategy.forMonotonousTimestamps()` | 假定时间戳单调递增，Watermark 直接跟随最大时间戳 | 数据严格有序或已在上游排序 |
| `WatermarkStrategy.forBoundedOutOfOrderness(Duration)` | 允许有界乱序，Watermark = 当前最大时间戳 - 乱序容忍时长 | 绝大多数乱序流 |
| `WatermarkStrategy.noWatermarks()` | 不生成 Watermark | 不需要事件时间的场景，如 `CheckpointDemoJob` 中仅做累计统计 |
| `WatermarkStrategy.forGenerator(...)` | 自定义 `WatermarkGenerator`，在 `onEvent` / `onPeriodicEmit` 中控制推进 | 需要根据分区、事件特征动态生成 Watermark |

SQL 中通过 DDL 的 `WATERMARK FOR` 子句声明：

```sql
CREATE TABLE events (
    user_id    STRING,
    amount     DECIMAL(10, 2),
    event_time TIMESTAMP(3),
    -- 允许 2 秒乱序：Watermark = 当前最大 event_time - 2 秒
    WATERMARK FOR event_time AS event_time - INTERVAL '2' SECOND
) WITH (
    'connector' = 'datagen',
    'number-of-rows' = '30'
);
```

### 3. 空闲分区与多并行度对齐

- **多并行度对齐**：下游算子的每个输入通道各自收到上游子任务的 Watermark，算子取所有通道 Watermark 的最小值。只要有一个通道不推进，窗口就不会触发。
- **空闲分区（Idleness）**：如果某个 Kafka 分区长时间没有数据，它的 Watermark 会停在原地。`withIdleness(Duration)` 会在指定时间内没有数据时把该分区标记为空闲，使其不再参与最小值计算；当新数据到达时恢复活跃。SQL 中对应的配置项是 `table.exec.source.idle-timeout`。
- **有界数据源结束**：`env.fromData(...)` 或 SQL 中有界 `datagen`（设置了 `number-of-rows`）在读完数据后会发出最大 Watermark（`Long.MAX_VALUE`），因此所有窗口都会被触发，作业可以正常结束。

```mermaid
flowchart TB
    subgraph Subtasks["上游并行子任务"]
        S1["子任务 1<br/>Watermark = 12000"]
        S2["子任务 2<br/>Watermark = 9000（空闲）"]
        S3["子任务 3<br/>Watermark = 15000"]
    end
    M["下游算子<br/>当前 Watermark = min(12000, 9000, 15000) = 9000"]
    I["S2 超过 withIdleness 阈值<br/>被标记为空闲"]
    M2["下游算子<br/>当前 Watermark = min(12000, 15000) = 12000"]
    S1 --> M
    S2 --> M
    S3 --> M
    S2 --> I --> M2
```

## 三、窗口类型与窗口 TVF

窗口把无界流切分成有限的时间区间。DataStream 中窗口必须作用在 `KeyedStream` 上（`windowAll` 除外），SQL 中窗口 TVF 会按窗口和分组键自动维护状态。

| 窗口类型 | 特点 | DataStream 分配器 | SQL 窗口 TVF |
| --- | --- | --- | --- |
| 滚动窗口（Tumbling） | 固定大小，窗口之间不重叠，每条数据属于一个窗口 | `TumblingEventTimeWindows.of(Duration)` | `TUMBLE(TABLE t, DESCRIPTOR(ts), INTERVAL '10' SECOND)` |
| 滑动窗口（Sliding） | 固定大小，按步长滑动，窗口可能重叠，每条数据属于多个窗口 | `SlidingEventTimeWindows.of(size, slide)` | `HOP(TABLE t, DESCRIPTOR(ts), INTERVAL '5' SECOND, INTERVAL '10' SECOND)` |
| 会话窗口（Session） | 按活动间隔切分，间隔内没有新数据则窗口结束，相邻会话可合并 | `EventTimeSessionWindows.withGap(Duration)` | `SESSION(TABLE t, DESCRIPTOR(ts), INTERVAL '5' SECOND)` |
| 累积窗口（Cumulative） | 固定步长输出，窗口起点固定、终点逐步扩展，适合“截至当前累计” | 无直接对应分配器，可用滑动窗口或自定义实现 | `CUMULATE(TABLE t, DESCRIPTOR(ts), INTERVAL '5' SECOND, INTERVAL '10' SECOND)` |

![四种窗口类型：滚动 / 滑动 / 累积 / 会话（动图）](../assets/animations/window-types.gif)

> **动图演示**：同一组事件（事件时间 1、3、6、11、13、17 秒）在四种窗口下的切分与触发过程——滚动窗口不重叠、滑动窗口相互重叠、累积窗口逐步扩展、会话窗口按间隔合并。

SQL 窗口 TVF 的典型写法：

```sql
SELECT window_start, window_end, user_id,
       COUNT(*) AS order_cnt, SUM(amount) AS total_amount
FROM TABLE(
    TUMBLE(TABLE events, DESCRIPTOR(event_time), INTERVAL '10' SECOND)
)
GROUP BY window_start, window_end, user_id;
```

> `HOP` 的参数顺序是“滑动步长、窗口大小”；`CUMULATE` 的参数顺序是“输出步长、最大窗口大小”。写反会导致窗口重叠关系与预期不符。

## 四、窗口触发、生命周期与迟到数据

### 1. 窗口何时触发

对于事件时间窗口，窗口的结束时间是 `window_end`，窗口能包含的最大时间戳是 `window_end - 1`。当 `Watermark >= window_end - 1` 时，窗口触发计算并输出结果。因此：

- Watermark 不推进，窗口就永远不会触发；
- 某个分区空闲、乱序超过容忍时长、或者上游没有发出 Watermark，都会让窗口“卡住”；
- 会话窗口没有固定结束时间，当 Watermark 超过“最后一次事件时间 + 会话间隔”时触发，多个会话合并时只保留合并后的结果。

### 2. 窗口生命周期

1. **创建**：第一条属于该窗口的数据到达时创建窗口状态；
2. **累积**：后续数据不断更新窗口状态（增量聚合只保存累加器）；
3. **触发**：Watermark 越过窗口结束时间，`Trigger` 触发计算并输出；
4. **清理**：在 `window_end + allowedLateness` 之后清理窗口状态与定时器。

### 3. 迟到数据

数据到达时，如果它所属窗口已经触发并清理，就称为迟到数据。DataStream 提供三种处理方式：

| 方式 | 作用 |
| --- | --- |
| `allowedLateness(Duration)` | 窗口触发后继续保留状态一段时间，迟到数据到达时再次触发窗口，输出更新结果 |
| `sideOutputLateData(OutputTag)` | 把超过允许迟到时间的数据输出到侧输出流，供单独处理或记录 |
| 直接丢弃 | 默认行为；SQL 窗口 TVF 对 Watermark 之后的迟到数据默认丢弃 |

```java
OutputTag<UserEvent> lateTag = new OutputTag<UserEvent>("late-events") {};

SingleOutputStreamOperator<String> result = events
        .keyBy(e -> e.user)
        .window(TumblingEventTimeWindows.of(Duration.ofSeconds(10)))
        .allowedLateness(Duration.ofSeconds(5))
        .sideOutputLateData(lateTag)
        .aggregate(new RevenueAggregate(), new WindowResultFunction());

DataStream<UserEvent> late = result.getSideOutput(lateTag);
```

### 4. Trigger、Evictor 与窗口聚合

DataStream 窗口提供三个可插拔组件：

- **Trigger**：决定何时触发窗口计算。默认事件时间窗口使用 `EventTimeTrigger`；常用自定义触发器还有 `CountTrigger`、`ProcessingTimeTrigger`、`ContinuousEventTimeTrigger` 等。`Trigger` 接口包含 `onElement`、`onEventTime`、`onProcessingTime`、`onMerge`、`clear` 方法。
- **Evictor**：在触发前或触发后从窗口状态中剔除元素，如 `CountEvictor`、`TimeEvictor`、`DeltaEvictor`。使用 Evictor 会缓存窗口元素，开销较大，能用增量聚合解决时优先不用。
- **WindowFunction / AggregateFunction**：`aggregate(AggregateFunction, ProcessWindowFunction)` 是推荐的增量聚合写法：`AggregateFunction` 逐条累加，状态只保存累加器；`ProcessWindowFunction` 在窗口触发时补充窗口起止时间等元数据。只用 `ProcessWindowFunction` 会把窗口内所有元素缓存到状态中，内存压力大。

## 五、定时器（Timer）

窗口之外，`KeyedProcessFunction` 提供了更灵活的时间控制能力。它支持两类定时器：

| 定时器 | 注册方法 | 触发条件 |
| --- | --- | --- |
| 事件时间定时器 | `ctx.timerService().registerEventTimeTimer(ts)` | Watermark 达到或超过 `ts` |
| 处理时间定时器 | `ctx.timerService().registerProcessingTimeTimer(ts)` | 系统时钟达到 `ts` |

关键点：

- 定时器按 `(key, timestamp)` 注册，相同 key 的相同时间戳只会触发一次；
- 定时器会写入状态并参与 Checkpoint，作业故障恢复后仍然有效；
- 可以用 `deleteEventTimeTimer(ts)` / `deleteProcessingTimeTimer(ts)` 取消；
- 定时器触发时回调 `onTimer(long timestamp, OnTimerContext ctx, Collector<Out> out)`；
- 在 `open(OpenContext openContext)` 中初始化状态，`timerState` 通常保存最近一次注册的时间戳，便于新事件到达时删除旧定时器；
- 定时器触发后记得 `clear()` 或更新状态，否则状态会无限增长。

```mermaid
sequenceDiagram
    participant E as "事件流"
    participant P as "KeyedProcessFunction"
    participant TS as "TimerService / 状态"
    participant W as "Watermark"
    E->>P: "alice 事件 ts=1000"
    P->>TS: "注册定时器 6000，保存 timerState=6000"
    E->>P: "alice 事件 ts=3000"
    P->>TS: "删除 6000，注册 8000，更新 timerState"
    W->>P: "Watermark 达到 8000（或作业结束发出最大 Watermark）"
    P->>P: "onTimer(8000)，清空状态并输出超时提醒"
```

## 六、原理深入

### 1. Watermark 的生成与传播细节

- **生成**：`WatermarkStrategy` 由 `TimestampAssigner` 与 `WatermarkGenerator` 组成。`forBoundedOutOfOrderness` 在每个事件到达时更新 `maxTimestamp`，周期性发出 `maxTimestamp - outOfOrderness` 的 Watermark；`forMonotonousTimestamps` 等价于乱序容忍为 0。
- **传播**：Watermark 与普通记录一样在网络中向下游传递，但不会跨分区聚合；下游算子的每个输入通道维护自己的 Watermark，取最小值作为算子当前的事件时间。
- **空闲与对齐**：`withIdleness` 只影响活跃性判断，不会改变乱序容忍度；如果分区恢复后带来的时间戳远小于当前 Watermark，属于该分区的迟到数据，窗口可能已经触发，需要结合 `allowedLateness` 或侧输出处理。
- **有界源结束**：Flink 对有界 Source 会在读取结束后发出 `MAX_WATERMARK`，所以批模式下或有界 `datagen` 的流作业中，所有事件时间窗口都会在作业结束前触发。如果上游是无界 Source 且长期没有数据，窗口就会一直等待。

### 2. 窗口状态与增量聚合

窗口算子为每个 `(key, window)` 维护一份窗口状态，并注册一个清理定时器（事件时间窗口注册到 `window_end + allowedLateness`）。使用 `aggregate(AggregateFunction, ProcessWindowFunction)` 时：

- `AggregateFunction` 的累加器（`ACC`）保存在窗口状态中，每来一条数据只做一次累加；
- 窗口触发时，把累加器交给 `ProcessWindowFunction.process`，补充窗口元数据后输出；
- 没有 `ProcessWindowFunction` 时直接输出累加器结果，效率更高；
- `AggregateFunction` 的累加器类应为 `public static`，有无参构造与可访问字段，避免序列化问题。

### 3. 定时器的存储与触发

`TimerService` 将定时器保存在内部状态中，事件时间定时器由 Watermark 驱动，处理时间定时器由系统时钟驱动。由于定时器属于 keyed state，它会随 Checkpoint 一起快照；作业从 Checkpoint 或 Savepoint 恢复后，未触发的定时器仍会继续生效。这也是为什么在 `ProcessFunctionTimerJob` 中，每个用户只需要保留一个最新定时器：新事件到达时删除旧定时器，避免同一用户堆积大量无效定时器。

## 七、动手实验

先确保本地环境已启动：

```bash
cd docker
docker compose up -d
docker compose ps
```

### 实验 1：SQL 事件时间 Watermark 与滚动窗口

脚本：[01-watermark-and-tumble-window.sql](../sql-labs/06-time-watermark/01-watermark-and-tumble-window.sql)

**实验目的**：观察 `WATERMARK FOR ... AS ... - INTERVAL '2' SECOND` 如何声明事件时间，以及 10 秒滚动窗口 TVF 的聚合结果。

```bash
cd docker
docker compose exec -T jobmanager ./bin/sql-client.sh -f /opt/sql-labs/06-time-watermark/01-watermark-and-tumble-window.sql

# 另开终端查看 print 输出（流模式结果在 TaskManager 日志中）
docker compose logs -f taskmanager | grep -E '\+I\[|\+U\[|\-U\['
```

脚本使用有界 `datagen`（30 条、每秒 50 条、事件时间随机分布在最近 30 秒内），读取结束后 Source 发出最大 Watermark，因此所有窗口都会触发，作业自动结束。日志中会出现类似输出（时间与数值随机，仅示意格式）：

```text
+I[2026-12-19T14:30:00.000, 2026-12-19T14:30:10.000, a1b, 3, 645.50]
+I[2026-12-19T14:30:10.000, 2026-12-19T14:30:20.000, x9z, 2, 310.00]
```

每个窗口的输出包含 `window_start`、`window_end`、`user_id`、`order_cnt`、`total_amount`。由于 Watermark 允许 2 秒乱序，事件时间早于 Watermark 的迟到数据会被窗口丢弃。

### 实验 2：SQL 滑动、累积、会话窗口 TVF

脚本：[02-window-tvf-types.sql](../sql-labs/06-time-watermark/02-window-tvf-types.sql)

**实验目的**：对比 `HOP`、`CUMULATE`、`SESSION` 三种窗口 TVF 的窗口划分与输出差异。

```bash
cd docker
docker compose exec -T jobmanager ./bin/sql-client.sh -f /opt/sql-labs/06-time-watermark/02-window-tvf-types.sql
docker compose logs -f taskmanager | grep -E '\+I\[|\+U\[|\-U\['
```

观察要点：

- `HOP` 步长 5 秒、大小 10 秒，同一条数据会落入两个重叠窗口，`window_start` 间隔 5 秒；
- `CUMULATE` 每 5 秒输出一次，窗口起点相同、终点从 5 秒扩展到 10 秒，适合“截至当前累计”；
- `SESSION` 间隔 5 秒，同一用户的活动会被合并为会话窗口，窗口起止时间不固定；
- 三个 `INSERT INTO` 写入同一个 print 表，日志中会混合出现三类窗口的输出。

### 实验 3：Java 事件时间滚动窗口

代码：[EventTimeWindowJob.java](../java-labs/src/main/java/com/flinkdocs/ch06/EventTimeWindowJob.java)，测试：[EventTimeWindowJobTest.java](../java-labs/src/test/java/com/flinkdocs/ch06/EventTimeWindowJobTest.java)

**实验目的**：掌握 `WatermarkStrategy.forBoundedOutOfOrderness`、`withTimestampAssigner`、`withIdleness`、`TumblingEventTimeWindows` 与增量聚合。

本地运行：

```bash
cd java-labs
mvn -q compile exec:exec -Dexec.mainClass=com.flinkdocs.ch06.EventTimeWindowJob
```

预期输出（5 个窗口结果，顺序可能略有不同）：

```text
window-revenue> alice 窗口[0, 10000) 订单数=2 总金额=300.00
window-revenue> bob 窗口[0, 10000) 订单数=1 总金额=50.00
window-revenue> alice 窗口[10000, 20000) 订单数=1 总金额=300.00
window-revenue> bob 窗口[10000, 20000) 订单数=1 总金额=150.00
window-revenue> alice 窗口[20000, 30000) 订单数=1 总金额=400.00
```

代码中 alice 的 `ts=4000` 在 `ts=11000` 之后到达，因为 Watermark 容忍 2 秒乱序，`[0, 10000)` 窗口直到 Watermark 达到 9999 才触发，所以 4000 的数据仍被正确计入。

运行单元测试：

```bash
mvn -q test -Dtest=EventTimeWindowJobTest
```

提交到 Docker 集群：

```bash
cd java-labs
mvn -q clean package -DskipTests
cd ../docker
docker compose exec jobmanager ./bin/flink run \
  -c com.flinkdocs.ch06.EventTimeWindowJob \
  /opt/flink/java-labs/target/flink-labs-1.0.0.jar
```

### 实验 4：Java ProcessFunction 事件时间定时器

代码：[ProcessFunctionTimerJob.java](../java-labs/src/main/java/com/flinkdocs/ch06/ProcessFunctionTimerJob.java)，测试：[ProcessFunctionTimerJobTest.java](../java-labs/src/test/java/com/flinkdocs/ch06/ProcessFunctionTimerJobTest.java)

**实验目的**：掌握 `KeyedProcessFunction`、`ValueState`、`registerEventTimeTimer`、`deleteEventTimeTimer` 与 `onTimer`，实现“用户超过 5 秒无新事件则提醒”。

本地运行：

```bash
cd java-labs
mvn -q compile exec:exec -Dexec.mainClass=com.flinkdocs.ch06.ProcessFunctionTimerJob
```

预期输出（顺序可能不同）：

```text
idle-users> bob 超过 5 秒无新事件，定时器触发时间=7000
idle-users> alice 超过 5 秒无新事件，定时器触发时间=20000
```

`alice` 在 `ts=1000`、`ts=3000` 时分别注册了 6000、8000 的定时器，但都在 `ts=15000` 的事件到达时被删除，最终只剩 `15000 + 5000 = 20000` 的定时器生效；`bob` 的最后事件为 `ts=2000`，定时器在 7000 触发。

运行单元测试：

```bash
mvn -q test -Dtest=ProcessFunctionTimerJobTest
```

提交到 Docker 集群：

```bash
cd docker
docker compose exec jobmanager ./bin/flink run \
  -c com.flinkdocs.ch06.ProcessFunctionTimerJob \
  /opt/flink/java-labs/target/flink-labs-1.0.0.jar
```

## 八、最佳实践与进阶技巧

1. **合理设置乱序容忍时长**：`forBoundedOutOfOrderness` 的值应覆盖绝大多数乱序，同时兼顾窗口延迟。容忍越长，结果越准但输出越晚；可通过监控 Watermark 与最新事件时间的差值来调参。
2. **务必处理空闲分区**：多分区 Kafka 场景下，空闲分区会拖住整个作业的 Watermark。使用 `withIdleness`（SQL 使用 `table.exec.source.idle-timeout`），并根据业务流量设置合理阈值。
3. **优先使用增量聚合**：`aggregate(AggregateFunction, ProcessWindowFunction)` 只保存累加器；避免仅用 `ProcessWindowFunction` 缓存窗口全部元素。
4. **及时清理定时器**：在 `onTimer` 中 `clear()` 状态，在新事件到达时删除旧定时器，防止定时器与状态无限增长。
5. **SQL 优先使用窗口 TVF**：`TUMBLE` / `HOP` / `CUMULATE` / `SESSION` 是 Flink SQL 推荐的窗口写法，配合 Watermark 使用；窗口 TVF 默认丢弃迟到数据，对迟到敏感的业务应在 DataStream 侧用 `allowedLateness` 或侧输出处理。
6. **注意水位与并行度**：下游 Watermark 取所有输入通道的最小值，增加并行度可能引入更多“慢通道”，需要结合监控观察 Watermark 滞后。
7. **会话窗口谨慎使用**：会话窗口需要合并状态，状态量随会话长度与 key 数量增长，建议配合状态 TTL 或控制会话间隔。

## 九、常见坑与排查

| 现象 | 可能原因 | 排查与处理 |
| --- | --- | --- |
| 窗口迟迟不输出 | Watermark 不推进：某个分区空闲、乱序超过容忍、上游未生成 Watermark | 在 Web UI 查看 Watermark 指标；检查是否设置 `withIdleness`；检查上游事件时间戳是否正常递增 |
| 有界数据源作业能结束，但 Kafka 作业窗口不触发 | 无界 Source 没有发出最大 Watermark，且后续无数据 | 这是正常现象；生产环境需要持续数据推进 Watermark，或配置空闲超时 |
| 窗口结果比预期少数据 | 数据迟到，窗口已触发并清理 | 增大乱序容忍时长；DataStream 使用 `allowedLateness` + 侧输出；SQL 检查事件时间与 Watermark 定义 |
| SQL 中 `WATERMARK` 不生效 | 事件时间列类型不是 `TIMESTAMP`/`TIMESTAMP_LTZ`，或 `WATERMARK FOR` 表达式与列类型不匹配 | 检查 DDL 类型与 `WATERMARK FOR` 表达式；确认事件时间列在 Watermark 之前已定义且类型为时间类型 |
| 作业并行度提高后窗口延迟变大 | 某个并行子任务空闲或处理慢，拉低下游 Watermark | 使用 `withIdleness`；排查数据倾斜与反压；查看各 subtask Watermark |
| 定时器不触发 | 使用了处理时间定时器但误以为事件时间；或 Watermark 永远达不到定时器时间 | 确认注册的是 `registerEventTimeTimer` 还是 `registerProcessingTimeTimer`；检查事件时间与 Watermark |
| 状态持续增长 | 定时器未清理、窗口未清理、或 `ListState` 无限追加 | 在 `onTimer` 清理状态；设置状态 TTL；检查窗口 `allowedLateness` 是否过大 |
| `AggregateFunction` 序列化报错 | 累加器类是匿名内部类、非静态内部类或缺少无参构造 | 将累加器定义为 `public static` 类，提供无参构造与 public 字段 |

## 十、本章小结

- Flink 2.3 中主要使用**事件时间**与**处理时间**；摄入时间作为历史概念，不再通过 `TimeCharacteristic` 配置。
- **Watermark** 是事件时间进度的单调递增信号，由 `WatermarkStrategy` 或 SQL `WATERMARK FOR` 生成；下游取各输入通道的最小值，空闲分区通过 `withIdleness` 处理。
- 事件时间窗口在 `Watermark >= window_end - 1` 时触发；窗口状态在 `window_end + allowedLateness` 之后清理。
- 窗口类型包括滚动、滑动、会话、累积；SQL 侧推荐使用 `TUMBLE` / `HOP` / `CUMULATE` / `SESSION` 窗口 TVF。
- DataStream 侧可通过 `allowedLateness`、`sideOutputLateData`、`Trigger`、`Evictor` 精细控制窗口行为；`aggregate(AggregateFunction, ProcessWindowFunction)` 是推荐的增量聚合写法。
- `KeyedProcessFunction` 的定时器会持久化到状态并参与 Checkpoint，使用时注意删除旧定时器、清理状态。

## 十一、自测题

1. **选择题**：下列关于 Watermark 的说法，正确的是？
   A. Watermark 是一个普通业务字段，会随窗口聚合一起输出
   B. 下游算子收到多个输入通道时，取所有通道 Watermark 的最大值
   C. Watermark 单调递增，含义是时间戳小于等于该值的数据应已到达
   D. 只要并行度大于 1，就不需要处理空闲分区
2. **简答题**：一个 10 秒滚动事件时间窗口 `[0, 10000)`，在什么条件下会触发？如果某个 Kafka 分区一直无数据会发生什么？
3. **简答题**：DataStream 中 `allowedLateness` 与 `sideOutputLateData` 有什么区别？SQL 窗口 TVF 默认如何处理迟到数据？
4. **操作题**：不修改 `EventTimeWindowJob` 源码，如何通过调整 Watermark 乱序容忍时长让 `[0, 10000)` 窗口更早输出？如果改为 `Duration.ZERO` 会发生什么？
5. **操作题**：写出使用 `KeyedProcessFunction` 为每个 key 维护“最后一次事件后 5 秒触发”的定时器的核心步骤，并说明为什么要删除旧定时器。

<details>
<summary>参考答案</summary>

1. **C**。Watermark 是事件时间进度信号，单调递增；下游取各通道最小值；空闲分区需要 `withIdleness` 或 `table.exec.source.idle-timeout` 处理。
2. 当 Watermark 达到或超过 `10000 - 1 = 9999` 时触发。如果某个 Kafka 分区一直无数据且未启用空闲检测，该分区的 Watermark 不推进，下游取最小值后整个作业的 Watermark 被拖住，窗口无法触发；启用 `withIdleness` 后该分区被标记为空闲，不再参与最小值计算。
3. `allowedLateness` 让窗口在触发后继续保留状态一段时间，迟到数据到达时再次触发窗口并输出更新；`sideOutputLateData` 把超过允许迟到时间的数据输出到侧输出流，供单独处理。SQL 窗口 TVF 默认丢弃 Watermark 之后的迟到数据。
4. 将 `forBoundedOutOfOrderness(Duration.ofSeconds(2))` 改为更小的值（例如 `Duration.ZERO` 或 `forMonotonousTimestamps()`），Watermark 推进更快，窗口更早触发。改为 `Duration.ZERO` 后，`alice` 的 `ts=4000` 在 `ts=11000` 之后到达时，`[0, 10000)` 窗口可能已经触发并清理，`ts=4000` 的数据会被丢弃或需要 `allowedLateness` 才能补算，导致窗口结果从 2 条变为 1 条。
5. 核心步骤：在 `open(OpenContext)` 中初始化 `ValueState<Long>`；在 `processElement` 中读取旧定时器时间戳，若存在则调用 `ctx.timerService().deleteEventTimeTimer(oldTimer)`；注册 `value.timestamp + 5000` 的事件时间定时器并更新状态；在 `onTimer` 中清空状态并输出结果。删除旧定时器是为了避免同一 key 堆积大量无效定时器，减少状态和无效触发。

</details>

## 十二、官方参考

- Flink 2.3 文档 · 时间与 Watermark 概念：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/concepts/time/>
- Flink 2.3 文档 · 生成 Watermark：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/datastream/event-time/generating_watermarks/>
- Flink 2.3 文档 · Windows：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/datastream/operators/windows/>
- Flink 2.3 文档 · ProcessFunction：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/datastream/operators/process_function/>
- Flink 2.3 文档 · 窗口 TVF：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/table/sql/queries/window-tvf/>
- Flink 2.3 文档 · 窗口聚合：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/table/sql/queries/window-agg/>
