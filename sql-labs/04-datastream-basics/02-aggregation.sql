-- ============================================================
-- 第 04 章 · SQL 聚合：GROUP BY / 聚合函数 / 条件聚合
-- 运行：docker compose exec -T jobmanager ./bin/sql-client.sh -f /opt/sql-labs/04-datastream-basics/02-aggregation.sql
-- ============================================================

SET 'execution.runtime-mode' = 'batch';
SET 'sql-client.execution.result-mode' = 'tableau';

CREATE TABLE orders (
    order_id BIGINT,
    user_id  STRING,
    category STRING,
    amount   DECIMAL(10, 2)
) WITH (
    'connector' = 'datagen',
    'number-of-rows' = '20',
    'fields.order_id.kind' = 'sequence',
    'fields.order_id.start' = '1',
    'fields.order_id.end' = '20',
    'fields.user_id.length' = '3',
    'fields.category.length' = '4',
    'fields.amount.min' = '10',
    'fields.amount.max' = '1000'
);

-- 按品类聚合：订单数、总金额、平均金额、最大金额
SELECT
    category,
    COUNT(*)                        AS order_cnt,
    SUM(amount)                     AS total_amount,
    ROUND(AVG(amount), 2)           AS avg_amount,
    MAX(amount)                     AS max_amount,
    -- 条件聚合：等价于“先 filter 再 count”
    COUNT(CASE WHEN amount >= 500 THEN 1 END) AS big_order_cnt
FROM orders
GROUP BY category
ORDER BY total_amount DESC;
