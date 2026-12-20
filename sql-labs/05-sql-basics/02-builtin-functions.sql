-- ============================================================
-- 第 05 章 · 常用内置函数速览
-- 运行：docker compose exec -T jobmanager ./bin/sql-client.sh -f /opt/sql-labs/05-sql-basics/02-builtin-functions.sql
-- ============================================================

SET 'execution.runtime-mode' = 'batch';
SET 'sql-client.execution.result-mode' = 'tableau';

SELECT
    -- 字符串函数
    UPPER('flink')                                AS upper_str,
    CONCAT('hello', '-', 'flink')                 AS concat_str,
    SUBSTRING('flink-sql', 1, 5)                  AS sub_str,
    REGEXP_REPLACE('138-1234-5678', '-', '')      AS cleaned_phone,
    -- 数学函数
    ROUND(3.14159, 2)                             AS rounded,
    ABS(-42)                                      AS abs_value,
    -- 条件函数
    COALESCE(CAST(NULL AS STRING), 'default')     AS coalesce_val,
    IF(1 > 0, 'yes', 'no')                        AS if_val,
    -- 时间函数
    CURRENT_TIMESTAMP                             AS now_ts,
    TIMESTAMPDIFF(MINUTE, TIMESTAMP '2026-01-01 10:00:00', TIMESTAMP '2026-01-01 10:25:30') AS diff_minutes,
    -- 类型转换
    CAST('123' AS INT) + 1                        AS cast_int;
