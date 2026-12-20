-- ============================================================
-- 第 07 章 · 去重：ROW_NUMBER() 保留每个 key 的最新一条
-- 运行：docker compose exec -T jobmanager ./bin/sql-client.sh -f /opt/sql-labs/07-state/02-dedup-row-number.sql
-- ============================================================

SET 'execution.runtime-mode' = 'batch';
SET 'sql-client.execution.result-mode' = 'tableau';

CREATE TABLE orders (
    order_id   BIGINT,
    user_id    STRING,
    amount     DECIMAL(10, 2),
    update_time TIMESTAMP(3)
) WITH (
    'connector' = 'datagen',
    'number-of-rows' = '15',
    'fields.order_id.kind' = 'random',
    'fields.order_id.min' = '1',
    'fields.order_id.max' = '5',
    'fields.user_id.length' = '2',
    'fields.amount.min' = '10',
    'fields.amount.max' = '100',
    'fields.update_time.kind' = 'random',
    'fields.update_time.max-past' = '60 s'
);

-- 同一 order_id 可能有多条更新，取 update_time 最大的一条作为最新值
SELECT order_id, user_id, amount, update_time
FROM (
    SELECT
        order_id,
        user_id,
        amount,
        update_time,
        ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY update_time DESC) AS rn
    FROM orders
)
WHERE rn = 1
ORDER BY order_id;
