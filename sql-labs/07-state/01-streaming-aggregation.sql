-- ============================================================
-- 第 07 章 · 有状态聚合：GROUP BY 背后的状态
-- 说明：流模式下 GROUP BY 会持续维护每个 key 的聚合状态，每条输入都会产生一条更新（changelog）。
-- 运行：docker compose exec -T jobmanager ./bin/sql-client.sh -f /opt/sql-labs/07-state/01-streaming-aggregation.sql
-- 观察：docker compose logs -f taskmanager | grep 'state_print'
-- ============================================================

SET 'execution.runtime-mode' = 'streaming';

CREATE TABLE user_events (
    user_id    STRING,
    action     STRING,
    amount     DECIMAL(10, 2)
) WITH (
    'connector' = 'datagen',
    'number-of-rows' = '20',
    'rows-per-second' = '20',
    'fields.user_id.length' = '2',
    'fields.action.length' = '3',
    'fields.amount.min' = '10',
    'fields.amount.max' = '100'
);

CREATE TABLE state_print (
    user_id      STRING,
    event_cnt    BIGINT,
    total_amount DECIMAL(10, 2)
) WITH (
    'connector' = 'print'
);

INSERT INTO state_print
SELECT
    user_id,
    COUNT(*)    AS event_cnt,
    SUM(amount) AS total_amount
FROM user_events
GROUP BY user_id;
