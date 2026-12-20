-- ============================================================
-- 第 03 章 · 第一个 Flink SQL 作业
-- 目标：用 datagen 生成 5 条订单数据，写入 print 连接器
-- 运行：docker compose exec -T jobmanager ./bin/sql-client.sh -f /opt/sql-labs/03-quickstart/01-hello-datagen.sql
-- 观察：docker compose logs -f taskmanager
-- ============================================================

SET 'execution.runtime-mode' = 'batch';
SET 'sql-client.execution.result-mode' = 'tableau';

-- 1. 定义源表：datagen 模拟订单数据
CREATE TABLE source_orders (
    order_id   BIGINT,
    user_id    BIGINT,
    amount     DECIMAL(10, 2),
    order_time TIMESTAMP(3)
) WITH (
    'connector' = 'datagen',
    'number-of-rows' = '5',
    'rows-per-second' = '5',
    'fields.order_id.kind' = 'sequence',
    'fields.order_id.start' = '1',
    'fields.order_id.end' = '5',
    'fields.user_id.min' = '1',
    'fields.user_id.max' = '3',
    'fields.amount.min' = '10',
    'fields.amount.max' = '100',
    'fields.order_time.kind' = 'random',
    'fields.order_time.max-past' = '10 s'
);

-- 2. 定义目标表：print 连接器（输出到 TaskManager 标准输出）
CREATE TABLE sink_print (
    order_id   BIGINT,
    user_id    BIGINT,
    amount     DECIMAL(10, 2),
    order_time TIMESTAMP(3)
) WITH (
    'connector' = 'print'
);

-- 3. 提交作业
INSERT INTO sink_print
SELECT order_id, user_id, amount, order_time
FROM source_orders;
