-- 题11 每个用户「7 天内复购」的次数占比
WITH d AS (SELECT DISTINCT user_id, order_date FROM dwd_order_detail),
l AS (
    SELECT user_id, order_date,
           LAG(order_date) OVER (PARTITION BY user_id ORDER BY order_date) AS prev_dt
    FROM d
),
g AS (
    SELECT user_id, DATEDIFF(order_date, prev_dt) AS gap
    FROM l WHERE prev_dt IS NOT NULL
)
SELECT COUNT(*)                                                                  AS total_repurchase,
       SUM(CASE WHEN gap <= 7 THEN 1 ELSE 0 END)                                 AS within_7d,
       ROUND(SUM(CASE WHEN gap <= 7 THEN 1 ELSE 0 END) / COUNT(*) * 100, 2)      AS within_7d_pct,
       ROUND(AVG(gap), 1)                                                        AS avg_gap_days
FROM g;
