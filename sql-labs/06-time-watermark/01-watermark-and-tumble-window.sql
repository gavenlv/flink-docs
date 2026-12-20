-- ============================================================
-- 第 06 章 · 事件时间 Watermark + 滚动窗口 TVF
-- 说明：datagen 生成有限条数据（number-of-rows），流模式下作业结束时会发出最大 Watermark，
--       从而触发所有窗口。输出在 TaskManager 日志中。
-- 运行：docker compose exec -T jobmanager ./bin/sql-client.sh -f /opt/sql-labs/06-time-watermark/01-watermark-and-tumble-window.sql
-- 观察：docker compose logs -f taskmanager | grep 'window_print'
-- ============================================================

SET 'execution.runtime-mode' = 'streaming';

CREATE TABLE events (
    user_id    STRING,
    amount     DECIMAL(10, 2),
    event_time TIMESTAMP(3),
    -- 声明事件时间字段与 Watermark：允许 2 秒乱序
    WATERMARK FOR event_time AS event_time - INTERVAL '2' SECOND
) WITH (
    'connector' = 'datagen',
    'number-of-rows' = '30',
    'rows-per-second' = '50',
    'fields.user_id.length' = '3',
    'fields.amount.min' = '10',
    'fields.amount.max' = '500',
    'fields.event_time.kind' = 'random',
    'fields.event_time.max-past' = '30 s'
);

CREATE TABLE window_print (
    window_start TIMESTAMP(3),
    window_end   TIMESTAMP(3),
    user_id      STRING,
    order_cnt    BIGINT,
    total_amount DECIMAL(10, 2)
) WITH (
    'connector' = 'print'
);

INSERT INTO window_print
SELECT
    window_start,
    window_end,
    user_id,
    COUNT(*)    AS order_cnt,
    SUM(amount) AS total_amount
FROM TABLE(
    TUMBLE(TABLE events, DESCRIPTOR(event_time), INTERVAL '10' SECOND)
)
GROUP BY window_start, window_end, user_id;
