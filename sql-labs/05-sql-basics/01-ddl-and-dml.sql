-- ============================================================
-- 第 05 章 · DDL 与 DML：计算列、写入 print 连接器
-- 运行：docker compose exec -T jobmanager ./bin/sql-client.sh -f /opt/sql-labs/05-sql-basics/01-ddl-and-dml.sql
-- 观察：docker compose logs -f taskmanager | grep 'sink_print'
-- ============================================================

SET 'execution.runtime-mode' = 'batch';

CREATE TABLE source_orders (
    order_id   BIGINT,
    user_id    STRING,
    price      DECIMAL(10, 2),
    quantity   INT,
    -- 计算列（Computed Column）：金额 = 单价 × 数量
    amount     AS price * quantity,
    order_time TIMESTAMP(3)
) WITH (
    'connector' = 'datagen',
    'number-of-rows' = '5',
    'fields.order_id.kind' = 'sequence',
    'fields.order_id.start' = '1',
    'fields.order_id.end' = '5',
    'fields.user_id.length' = '4',
    'fields.price.min' = '10',
    'fields.price.max' = '500',
    'fields.quantity.min' = '1',
    'fields.quantity.max' = '5',
    'fields.order_time.kind' = 'random',
    'fields.order_time.max-past' = '10 s'
);

CREATE TABLE sink_print (
    order_id BIGINT,
    user_id  STRING,
    amount   DECIMAL(10, 2),
    level    STRING
) WITH (
    'connector' = 'print'
);

INSERT INTO sink_print
SELECT
    order_id,
    user_id,
    amount,
    CASE
        WHEN amount >= 1000 THEN 'HIGH'
        WHEN amount >= 300  THEN 'MEDIUM'
        ELSE 'LOW'
    END AS level
FROM source_orders;
