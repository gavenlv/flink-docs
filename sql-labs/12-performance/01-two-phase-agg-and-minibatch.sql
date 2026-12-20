-- ============================================================
-- 第 12 章 · 性能调优配置：两阶段聚合 + MiniBatch + 执行计划查看
-- 运行：docker compose exec -T jobmanager ./bin/sql-client.sh -f /opt/sql-labs/12-performance/01-two-phase-agg-and-minibatch.sql
-- ============================================================

SET 'execution.runtime-mode' = 'streaming';

-- 两阶段聚合：COUNT(DISTINCT) 等场景先在本地预聚合，再全局聚合，缓解热点
SET 'table.optimizer.agg-phase-strategy' = 'TWO_PHASE';
-- MiniBatch：攒一小批再触发状态访问，显著降低状态读写与序列化开销（用吞吐换延迟）
SET 'table.exec.mini-batch.enabled' = 'true';
SET 'table.exec.mini-batch.allow-latency' = '2 s';
SET 'table.exec.mini-batch.size' = '5000';
-- 开启本地聚合与拆分 distinct 聚合
SET 'table.optimizer.distinct-agg.split.enabled' = 'true';

CREATE TABLE orders (
    user_id  STRING,
    category STRING,
    amount   DECIMAL(10, 2)
) WITH (
    'connector' = 'datagen',
    'number-of-rows' = '100',
    'rows-per-second' = '100',
    'fields.user_id.length' = '3',
    'fields.category.length' = '3',
    'fields.amount.min' = '10',
    'fields.amount.max' = '1000'
);

-- 查看优化后的执行计划（包含 LocalAggregate / GlobalAggregate 等算子）
EXPLAIN PLAN FOR
SELECT
    category,
    COUNT(DISTINCT user_id) AS uv,
    SUM(amount)             AS gmv
FROM orders
GROUP BY category;
