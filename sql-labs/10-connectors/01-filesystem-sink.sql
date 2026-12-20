-- ============================================================
-- 第 10 章 · Filesystem 连接器：把结果写入文件系统（JSON 格式）
-- 运行：docker compose exec -T jobmanager ./bin/sql-client.sh -f /opt/sql-labs/10-connectors/01-filesystem-sink.sql
-- 结果：宿主机 docker/data/sql-filesystem/ 目录下生成 JSON 文件
-- ============================================================

SET 'execution.runtime-mode' = 'batch';

CREATE TABLE orders (
    order_id BIGINT,
    user_id  STRING,
    amount   DECIMAL(10, 2)
) WITH (
    'connector' = 'datagen',
    'number-of-rows' = '10',
    'fields.order_id.kind' = 'sequence',
    'fields.order_id.start' = '1',
    'fields.order_id.end' = '10',
    'fields.user_id.length' = '4',
    'fields.amount.min' = '10',
    'fields.amount.max' = '500'
);

CREATE TABLE sink_filesystem (
    order_id BIGINT,
    user_id  STRING,
    amount   DECIMAL(10, 2)
) WITH (
    'connector' = 'filesystem',
    'path' = 'file:///opt/flink/data/sql-filesystem',
    'format' = 'json',
    -- 批模式下只写一个分桶，便于查看
    'sink.rolling-policy.file-size' = '128MB',
    'sink.rolling-policy.rollover-interval' = '1 h'
);

INSERT INTO sink_filesystem
SELECT order_id, user_id, amount FROM orders;
