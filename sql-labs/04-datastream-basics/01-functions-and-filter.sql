-- ============================================================
-- 第 04 章 · SQL 视角下的“算子”：filter / map（计算列）
-- 说明：使用固定数据集演示 WHERE 过滤，结果可复现。
--       预期只保留 order_id = 1 与 4 两条已支付且金额 >= 100 的订单。
-- 运行：docker compose exec -T jobmanager ./bin/sql-client.sh -f /opt/sql-labs/04-datastream-basics/01-functions-and-filter.sql
-- ============================================================

SET 'execution.runtime-mode' = 'batch';
SET 'sql-client.execution.result-mode' = 'tableau';

CREATE TEMPORARY VIEW orders AS
SELECT * FROM (VALUES
    (1, 'alice', 'phone',  CAST(1500.00 AS DECIMAL(10,2)), 'PAID'),
    (2, 'bob',   'book',   CAST(50.00   AS DECIMAL(10,2)), 'PAID'),
    (3, 'carol', 'laptop', CAST(2000.00 AS DECIMAL(10,2)), 'NEW'),
    (4, 'dave',  'book',   CAST(120.00  AS DECIMAL(10,2)), 'PAID'),
    (5, 'alice', 'book',   CAST(80.00   AS DECIMAL(10,2)), 'CANCELLED')
) AS t(order_id, user_id, category, amount, status);

-- WHERE 相当于 filter：只保留已支付且金额 >= 100 的订单
SELECT order_id, user_id, category, amount, status
FROM orders
WHERE status = 'PAID' AND amount >= 100
ORDER BY order_id;

-- SELECT 中的表达式相当于 map：新增计算列
SELECT
    order_id,
    user_id,
    amount,
    amount * 0.9 AS discounted_amount
FROM orders
WHERE status = 'PAID'
ORDER BY order_id;
