-- 题10 找出连续 3 天 GMV 下降的日期（连着两个 LAG 比较）
WITH d AS (
    SELECT order_date, SUM(amount) AS gmv FROM dwd_order_detail GROUP BY order_date
),
l AS (
    SELECT order_date, gmv,
           LAG(gmv, 1) OVER (ORDER BY order_date) AS gmv_1,
           LAG(gmv, 2) OVER (ORDER BY order_date) AS gmv_2
    FROM d
)
SELECT order_date,
       ROUND(gmv_2, 0) AS gmv_d2,
       ROUND(gmv_1, 0) AS gmv_d1,
       ROUND(gmv, 0)   AS gmv_d0
FROM l
WHERE gmv < gmv_1 AND gmv_1 < gmv_2
ORDER BY order_date
LIMIT 10;
