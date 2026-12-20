-- ============================================================
-- 第 09 章 · 多表 Join：INNER JOIN / LEFT JOIN / 自连接
-- 运行：docker compose exec -T jobmanager ./bin/sql-client.sh -f /opt/sql-labs/09-table-api/01-joins.sql
-- ============================================================

SET 'execution.runtime-mode' = 'batch';
SET 'sql-client.execution.result-mode' = 'tableau';

CREATE TEMPORARY VIEW orders AS
SELECT * FROM (VALUES
    (1001, 1, 'phone', 6999.00),
    (1002, 1, 'book', 39.00),
    (1003, 2, 'book', 59.00),
    (1004, 4, 'laptop', 120.00)
) AS t(order_id, user_id, category, amount);

CREATE TEMPORARY VIEW users AS
SELECT * FROM (VALUES
    (1, 'Alice', 'Shanghai'),
    (2, 'Bob', 'Beijing'),
    (3, 'Carol', 'Shenzhen')
) AS t(user_id, name, city);

-- INNER JOIN：只保留能匹配到用户的订单
SELECT u.name, u.city, o.order_id, o.amount
FROM orders o
JOIN users u ON o.user_id = u.user_id
ORDER BY o.order_id;

-- LEFT JOIN：保留所有订单，维表缺失补 NULL
SELECT o.order_id, u.name, u.city, o.amount
FROM orders o
LEFT JOIN users u ON o.user_id = u.user_id
ORDER BY o.order_id;
