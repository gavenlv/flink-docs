-- ============================================================
-- 第 03 章 · 不建表也能跑 SQL：VALUES + 聚合
-- 运行：docker compose exec -T jobmanager ./bin/sql-client.sh -f /opt/sql-labs/03-quickstart/02-hello-values.sql
-- ============================================================

SET 'execution.runtime-mode' = 'batch';
SET 'sql-client.execution.result-mode' = 'tableau';

-- 直接用 VALUES 构造临时数据，按 name 分组计数
SELECT
    name,
    COUNT(*) AS cnt
FROM (VALUES ('Bob'), ('Alice'), ('Greg'), ('Bob')) AS t(name)
GROUP BY name
ORDER BY name;
