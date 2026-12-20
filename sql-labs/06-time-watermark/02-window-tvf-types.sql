-- ============================================================
-- 第 06 章 · 窗口 TVF 三种类型：滑动（HOP）、累积（CUMULATE）、会话（SESSION）
-- 运行：docker compose exec -T jobmanager ./bin/sql-client.sh -f /opt/sql-labs/06-time-watermark/02-window-tvf-types.sql
-- 观察：docker compose logs -f taskmanager | grep 'window_print'
-- ============================================================

SET 'execution.runtime-mode' = 'streaming';

CREATE TABLE events (
    user_id    STRING,
    amount     DECIMAL(10, 2),
    event_time TIMESTAMP(3),
    WATERMARK FOR event_time AS event_time - INTERVAL '2' SECOND
) WITH (
    'connector' = 'datagen',
    'number-of-rows' = '40',
    'rows-per-second' = '50',
    'fields.user_id.length' = '2',
    'fields.amount.min' = '10',
    'fields.amount.max' = '100',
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

-- 1) 滑动窗口：窗口大小 10 秒，滑动步长 5 秒（每条数据属于 2 个窗口）
INSERT INTO window_print
SELECT window_start, window_end, user_id, COUNT(*) AS order_cnt, SUM(amount) AS total_amount
FROM TABLE(HOP(TABLE events, DESCRIPTOR(event_time), INTERVAL '5' SECOND, INTERVAL '10' SECOND))
GROUP BY window_start, window_end, user_id;

-- 2) 累积窗口：每 5 秒输出一次，从窗口起点累计到当前（适合“截至当前累计”报表）
INSERT INTO window_print
SELECT window_start, window_end, user_id, COUNT(*) AS order_cnt, SUM(amount) AS total_amount
FROM TABLE(CUMULATE(TABLE events, DESCRIPTOR(event_time), INTERVAL '5' SECOND, INTERVAL '10' SECOND))
GROUP BY window_start, window_end, user_id;

-- 3) 会话窗口：间隔 5 秒无新事件则结束一个会话（需要 sink 允许更新/追加，这里用 print 观察）
INSERT INTO window_print
SELECT window_start, window_end, user_id, COUNT(*) AS order_cnt, SUM(amount) AS total_amount
FROM TABLE(SESSION(TABLE events, DESCRIPTOR(event_time), INTERVAL '5' SECOND))
GROUP BY window_start, window_end, user_id;
