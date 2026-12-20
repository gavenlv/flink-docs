-- ============================================================
-- 第 10 章 · Kafka → Flink SQL 清洗 → Kafka（流式长运行作业）
-- 前置：
--   docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:29092 \
--     --create --topic orders-input --partitions 3 --replication-factor 1
--   docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:29092 \
--     --create --topic orders-output --partitions 3 --replication-factor 1
-- 运行（交互式 SQL Client 中执行，或使用 -f 提交后另开终端生产消息）：
--   docker compose exec jobmanager ./bin/sql-client.sh
-- 观察输出：
--   docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
--     --bootstrap-server localhost:29092 --topic orders-output --from-beginning
-- ============================================================

SET 'execution.runtime-mode' = 'streaming';
SET 'execution.checkpointing.interval' = '5s';
SET 'execution.checkpointing.mode' = 'EXACTLY_ONCE';

-- 源表：读取 orders-input 中的原始 JSON 订单
CREATE TABLE kafka_source (
    order_id BIGINT,
    user_id  STRING,
    amount   DECIMAL(10, 2),
    status   STRING
) WITH (
    'connector' = 'kafka',
    'topic' = 'orders-input',
    'properties.bootstrap.servers' = 'kafka:29092',
    'properties.group.id' = 'flink-labs-sql-kafka-source',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'json'
);

-- 目标表：写入 orders-output，Exactly-Once（依赖 Checkpoint 两阶段提交）
CREATE TABLE kafka_sink (
    order_id BIGINT,
    user_id  STRING,
    amount   DECIMAL(10, 2),
    level    STRING
) WITH (
    'connector' = 'kafka',
    'topic' = 'orders-output',
    'properties.bootstrap.servers' = 'kafka:29092',
    'format' = 'json',
    'sink.delivery-guarantee' = 'exactly-once',
    'sink.transactional-id-prefix' = 'flink-labs-sql-kafka-',
    -- Kafka 默认 transaction.max.timeout.ms=900000，Flink 默认 3600000，需对齐避免事务初始化失败
    'properties.transaction.timeout.ms' = '900000'
);

-- 清洗与转换：只保留已支付订单，并按金额打标
INSERT INTO kafka_sink
SELECT
    order_id,
    user_id,
    amount,
    CASE WHEN amount >= 1000 THEN 'HIGH' ELSE 'NORMAL' END AS level
FROM kafka_source
WHERE status = 'PAID';
