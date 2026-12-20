-- ============================================================
-- 第 07 章 · 状态 TTL：为流聚合设置状态过期时间
-- 说明：table.exec.state.ttl 控制流作业中聚合/连接状态的空闲过期时间，
--       避免 key 基数无限增长导致状态膨胀。
-- 运行：docker compose exec -T jobmanager ./bin/sql-client.sh -f /opt/sql-labs/07-state/03-state-ttl.sql
-- ============================================================

SET 'execution.runtime-mode' = 'streaming';
-- 状态 10 秒未更新即过期清理
SET 'table.exec.state.ttl' = '10 s';

CREATE TABLE user_events (
    user_id STRING,
    amount  DECIMAL(10, 2)
) WITH (
    'connector' = 'datagen',
    'number-of-rows' = '15',
    'rows-per-second' = '10',
    'fields.user_id.length' = '2',
    'fields.amount.min' = '10',
    'fields.amount.max' = '100'
);

CREATE TABLE ttl_print (
    user_id   STRING,
    order_cnt BIGINT,
    total     DECIMAL(10, 2)
) WITH (
    'connector' = 'print'
);

INSERT INTO ttl_print
SELECT user_id, COUNT(*) AS order_cnt, SUM(amount) AS total
FROM user_events
GROUP BY user_id;
