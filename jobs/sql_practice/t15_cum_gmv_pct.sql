-- 题15 当月累计 GMV 占当月总额的百分比（进度条口径）
WITH d AS (
    SELECT date_format(order_date, 'yyyy-MM') AS ym,
           order_date,
           SUM(amount)                        AS gmv
    FROM dwd_order_detail
    GROUP BY date_format(order_date, 'yyyy-MM'), order_date
),
c AS (
    SELECT ym, order_date, gmv,
           SUM(gmv) OVER (PARTITION BY ym ORDER BY order_date
                          ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS cum_gmv,
           SUM(gmv) OVER (PARTITION BY ym)                                  AS month_gmv
    FROM d
)
SELECT ym, order_date,
       ROUND(gmv, 0)                               AS daily_gmv,
       ROUND(cum_gmv, 0)                           AS cum_gmv,
       ROUND(cum_gmv / month_gmv * 100, 2)         AS progress_pct
FROM c
WHERE ym = '2026-03'
ORDER BY order_date
LIMIT 10;
