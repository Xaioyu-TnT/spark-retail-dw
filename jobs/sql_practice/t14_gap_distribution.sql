-- 题14 复购间隔的分布（分桶统计）
WITH d AS (SELECT DISTINCT user_id, order_date FROM dwd_order_detail),
l AS (
    SELECT user_id, order_date,
           LAG(order_date) OVER (PARTITION BY user_id ORDER BY order_date) AS prev_dt
    FROM d
),
g AS (
    SELECT DATEDIFF(order_date, prev_dt) AS gap FROM l WHERE prev_dt IS NOT NULL
)
SELECT CASE WHEN gap <= 1  THEN '0-1 天'
            WHEN gap <= 7  THEN '2-7 天'
            WHEN gap <= 30 THEN '8-30 天'
            ELSE '30 天以上' END                    AS gap_bucket,
       COUNT(*)                                     AS cnt,
       ROUND(COUNT(*) / SUM(COUNT(*)) OVER () * 100, 2) AS pct
FROM g
GROUP BY CASE WHEN gap <= 1  THEN '0-1 天'
              WHEN gap <= 7  THEN '2-7 天'
              WHEN gap <= 30 THEN '8-30 天'
              ELSE '30 天以上' END
ORDER BY pct DESC;
