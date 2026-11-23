-- 题13 每天的新客 GMV 与老客 GMV 拆分
WITH f AS (SELECT user_id, MIN(order_date) AS first_dt FROM dwd_order_detail GROUP BY user_id),
j AS (
    SELECT d.order_date, d.amount,
           CASE WHEN d.order_date = f.first_dt THEN 'new' ELSE 'old' END AS user_type
    FROM dwd_order_detail d JOIN f ON d.user_id = f.user_id
)
SELECT order_date,
       ROUND(SUM(CASE WHEN user_type = 'new' THEN amount ELSE 0 END), 2) AS new_gmv,
       ROUND(SUM(CASE WHEN user_type = 'old' THEN amount ELSE 0 END), 2) AS old_gmv,
       ROUND(SUM(amount), 2)                                             AS total_gmv
FROM j
GROUP BY order_date
ORDER BY order_date
LIMIT 6;
