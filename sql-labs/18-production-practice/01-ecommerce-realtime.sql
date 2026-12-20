-- ============================================================
-- 第 18 章 · 综合实战：电商实时订单分析（ODS → DWD → DWS → ADS）
-- 架构：
--   Kafka ods_orders（原始订单 JSON）
--     → ODS：读取原始字段，用计算列把字符串时间转成事件时间 event_time
--     → DWD：过滤无效/未支付订单，标准化字段
--     → DWS：10 秒滚动窗口，按品类统计 GMV 与订单数
--     → ADS：输出到 print（可替换为 Kafka / 数据库 / 数据湖）
-- 前置：
--   docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:29092 \
--     --create --if-not-exists --topic ods_orders --partitions 3 --replication-factor 1
-- 运行：docker compose exec jobmanager ./bin/sql-client.sh -f /opt/sql-labs/18-production-practice/01-ecommerce-realtime.sql
-- 生产测试消息示例（宿主机执行，注意发送时间递增的消息以推进 Watermark）：
--   {"order_id":1,"user_id":"u1","category":"phone","amount":6999.00,"status":"PAID","order_time":"2026-12-19 10:00:01"}
--   {"order_id":2,"user_id":"u2","category":"book","amount":59.00,"status":"PAID","order_time":"2026-12-19 10:00:20"}
-- ============================================================

SET 'execution.runtime-mode' = 'streaming';
SET 'execution.checkpointing.interval' = '5s';
SET 'execution.checkpointing.mode' = 'EXACTLY_ONCE';
-- 关键配置：Kafka 多分区中若存在长期无数据的分区，会拖住 Watermark 导致窗口不触发；
-- 设置空闲超时后，无数据分区会被标记为空闲，Watermark 正常推进
SET 'table.exec.source.idle-timeout' = '5 s';

-- ========== ODS：原始订单流 ==========
-- 说明：Flink JSON Format 对 TIMESTAMP 字段的解析格式较严格，这里把 order_time 作为 STRING 读入，
--       再用计算列 TO_TIMESTAMP 显式转换为事件时间 event_time，并在其上声明 Watermark。
CREATE TABLE ods_orders (
    order_id   BIGINT,
    user_id    STRING,
    category   STRING,
    amount     DECIMAL(10, 2),
    status     STRING,
    order_time STRING,
    event_time AS TO_TIMESTAMP(order_time, 'yyyy-MM-dd HH:mm:ss'),
    WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND
) WITH (
    'connector' = 'kafka',
    'topic' = 'ods_orders',
    'properties.bootstrap.servers' = 'kafka:29092',
    'properties.group.id' = 'flink-labs-ecommerce-ods',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'json',
    'json.fail-on-missing-field' = 'false',
    'json.ignore-parse-errors' = 'false'
);

-- ========== DWD：清洗后的明细视图 ==========
CREATE TEMPORARY VIEW dwd_orders AS
SELECT
    order_id,
    user_id,
    category,
    amount,
    event_time
FROM ods_orders
WHERE status = 'PAID'
  AND amount > 0
  AND user_id IS NOT NULL
  AND event_time IS NOT NULL;

-- ========== ADS：品类实时 GMV 结果输出 ==========
CREATE TABLE ads_category_gmv (
    window_start TIMESTAMP(3),
    window_end   TIMESTAMP(3),
    category     STRING,
    order_cnt    BIGINT,
    gmv          DECIMAL(10, 2)
) WITH (
    'connector' = 'print'
);

-- ========== DWS：10 秒滚动窗口按品类聚合 ==========
INSERT INTO ads_category_gmv
SELECT
    window_start,
    window_end,
    category,
    COUNT(*)    AS order_cnt,
    SUM(amount) AS gmv
FROM TABLE(
    TUMBLE(TABLE dwd_orders, DESCRIPTOR(event_time), INTERVAL '10' SECOND)
)
GROUP BY window_start, window_end, category;
