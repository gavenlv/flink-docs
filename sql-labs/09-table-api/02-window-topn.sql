-- ============================================================
-- 第 09 章 · 窗口 TopN：每个 10 秒窗口内销售额最高的前 2 个品类
-- 运行：docker compose exec -T jobmanager ./bin/sql-client.sh -f /opt/sql-labs/09-table-api/02-window-topn.sql
-- 观察：docker compose logs -f taskmanager | grep 'topn_print'
-- ============================================================

SET 'execution.runtime-mode' = 'streaming';

CREATE TABLE orders (
    category   STRING,
    amount     DECIMAL(10, 2),
    order_time TIMESTAMP(3),
    WATERMARK FOR order_time AS order_time - INTERVAL '2' SECOND
) WITH (
    'connector' = 'datagen',
    'number-of-rows' = '60',
    'rows-per-second' = '60',
    'fields.category.length' = '3',
    'fields.amount.min' = '10',
    'fields.amount.max' = '500',
    'fields.order_time.kind' = 'random',
    'fields.order_time.max-past' = '20 s'
);

CREATE TABLE topn_print (
    window_start TIMESTAMP(3),
    window_end   TIMESTAMP(3),
    category     STRING,
    total_amount DECIMAL(10, 2),
    rn           BIGINT
) WITH (
    'connector' = 'print'
);

INSERT INTO topn_print
SELECT window_start, window_end, category, total_amount, rn
FROM (
    SELECT
        window_start,
        window_end,
        category,
        total_amount,
        ROW_NUMBER() OVER (PARTITION BY window_start, window_end ORDER BY total_amount DESC) AS rn
    FROM (
        SELECT
            window_start,
            window_end,
            category,
            SUM(amount) AS total_amount
        FROM TABLE(TUMBLE(TABLE orders, DESCRIPTOR(order_time), INTERVAL '10' SECOND))
        GROUP BY window_start, window_end, category
    )
)
WHERE rn <= 2;
