-- ============================================================
-- 第 08 章 · Savepoint 演练作业（Kafka 源 + 有状态聚合）
-- 前置：已创建主题 orders-input，并已向其中写入若干 JSON 订单消息
--   docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:29092 \
--     --create --if-not-exists --topic orders-input --partitions 3 --replication-factor 1
-- 运行：docker compose exec jobmanager ./bin/sql-client.sh -f /opt/sql-labs/08-checkpoint/02-kafka-savepoint-job.sql
-- 记录返回的 Job ID，随后按第 08 章 README 的步骤触发 Savepoint 并恢复
-- ============================================================

SET 'execution.runtime-mode' = 'streaming';
SET 'execution.checkpointing.interval' = '5s';
SET 'execution.checkpointing.mode' = 'EXACTLY_ONCE';
SET 'execution.checkpointing.externalized-checkpoint-retention' = 'RETAIN_ON_CANCELLATION';

CREATE TABLE kafka_orders (
    order_id BIGINT,
    user_id  STRING,
    amount   DECIMAL(10, 2),
    status   STRING
) WITH (
    'connector' = 'kafka',
    'topic' = 'orders-input',
    'properties.bootstrap.servers' = 'kafka:29092',
    'properties.group.id' = 'flink-labs-savepoint-demo',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'json'
);

CREATE TABLE total_print (
    user_id      STRING,
    order_cnt    BIGINT,
    total_amount DECIMAL(10, 2)
) WITH (
    'connector' = 'print'
);

INSERT INTO total_print
SELECT
    user_id,
    COUNT(*)    AS order_cnt,
    SUM(amount) AS total_amount
FROM kafka_orders
WHERE status = 'PAID'
GROUP BY user_id;
