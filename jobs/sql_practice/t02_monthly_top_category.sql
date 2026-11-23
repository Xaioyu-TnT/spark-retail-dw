-- 题2 每个月的 Top1 品类（窗口函数 + 外层过滤）
WITH m AS (
    SELECT date_format(order_date, 'yyyy-MM') AS ym,
           category,
           SUM(amount)                        AS gmv
    FROM dwd_order_detail
    GROUP BY date_format(order_date, 'yyyy-MM'), category
),
r AS (
    SELECT ym, category, gmv,
           ROW_NUMBER() OVER (PARTITION BY ym ORDER BY gmv DESC) AS rn
    FROM m
)
SELECT ym, category, ROUND(gmv, 2) AS gmv
FROM r
WHERE rn = 1
ORDER BY ym;
