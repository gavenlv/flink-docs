-- ============================================================
-- 第 11 章 · SQL CEP：MATCH_RECOGNIZE 检测连续 3 笔大额交易
-- 说明：使用固定数据集演示，结果可复现。
--       alice 有 4 笔交易，其中前 3 笔均 > 1000，触发一次匹配；
--       bob 的金额都 <= 1000，不触发。
-- 运行：docker compose exec -T jobmanager ./bin/sql-client.sh -f /opt/sql-labs/11-cep/01-match-recognize.sql
-- ============================================================

SET 'execution.runtime-mode' = 'batch';
SET 'sql-client.execution.result-mode' = 'tableau';

CREATE TEMPORARY VIEW transactions AS
SELECT * FROM (VALUES
    ('tx-1', 'alice', CAST(1500.00 AS DECIMAL(10,2)), TIMESTAMP '2026-01-01 10:00:00'),
    ('tx-2', 'alice', CAST(1200.00 AS DECIMAL(10,2)), TIMESTAMP '2026-01-01 10:00:10'),
    ('tx-3', 'alice', CAST(2200.00 AS DECIMAL(10,2)), TIMESTAMP '2026-01-01 10:00:20'),
    ('tx-4', 'alice', CAST(3000.00 AS DECIMAL(10,2)), TIMESTAMP '2026-01-01 10:00:30'),
    ('tx-5', 'bob',   CAST(500.00  AS DECIMAL(10,2)), TIMESTAMP '2026-01-01 10:00:05'),
    ('tx-6', 'bob',   CAST(600.00  AS DECIMAL(10,2)), TIMESTAMP '2026-01-01 10:00:15'),
    ('tx-7', 'bob',   CAST(700.00  AS DECIMAL(10,2)), TIMESTAMP '2026-01-01 10:00:25')
) AS t(tx_id, user_id, amount, tx_time);

-- 在流模式下，如果 transactions 是带 Watermark 的流表，
-- 可把 ORDER BY tx_time 改为按事件时间排序，并加上 WITHIN INTERVAL '1' MINUTE 限制时间跨度。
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
