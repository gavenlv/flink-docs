-- ============================================================
-- 第 08 章 · Checkpoint 配置示例（SQL Client）
-- 说明：SET 语句只对当前 SQL Client 会话提交的作业生效。
-- 运行：docker compose exec -T jobmanager ./bin/sql-client.sh -f /opt/sql-labs/08-checkpoint/01-checkpoint-config.sql
-- ============================================================

SET 'execution.runtime-mode' = 'streaming';

-- 每 5 秒触发一次 Checkpoint，Exactly-Once 语义
SET 'execution.checkpointing.interval' = '5s';
SET 'execution.checkpointing.mode' = 'EXACTLY_ONCE';
SET 'execution.checkpointing.min-pause' = '2s';
SET 'execution.checkpointing.timeout' = '60s';
SET 'execution.checkpointing.max-concurrent-checkpoints' = '1';
-- 取消作业时保留外部化 Checkpoint
SET 'execution.checkpointing.externalized-checkpoint-retention' = 'RETAIN_ON_CANCELLATION';
SET 'execution.checkpointing.unaligned.enabled' = 'false';
-- 状态后端：hashmap（默认堆内存）| rocksdb | forst
SET 'state.backend.type' = 'hashmap';
-- 重启策略：固定延迟重启，最多 3 次，每次间隔 5 秒
SET 'restart-strategy.type' = 'fixed-delay';
SET 'restart-strategy.fixed-delay.attempts' = '3';
SET 'restart-strategy.fixed-delay.delay' = '5s';

CREATE TABLE events (
    user_id STRING,
    amount  DECIMAL(10, 2)
) WITH (
    'connector' = 'datagen',
    'number-of-rows' = '50',
    'rows-per-second' = '5',
    'fields.user_id.length' = '2',
    'fields.amount.min' = '10',
    'fields.amount.max' = '100'
);

CREATE TABLE checkpoint_print (
    user_id   STRING,
    order_cnt BIGINT,
    total     DECIMAL(10, 2)
) WITH (
    'connector' = 'print'
);

INSERT INTO checkpoint_print
SELECT user_id, COUNT(*) AS order_cnt, SUM(amount) AS total
FROM events
GROUP BY user_id;
