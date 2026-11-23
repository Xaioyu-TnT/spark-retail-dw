-- 题6 一次算 D1 / D3 / D7 三档留存
WITH f AS (
    SELECT user_id, MIN(order_date) AS first_dt FROM dwd_order_detail GROUP BY user_id
)
SELECT f.first_dt AS dt,
       COUNT(DISTINCT f.user_id) AS new_users,
       ROUND(COUNT(DISTINCT CASE WHEN d.order_date = date_add(f.first_dt, 1) THEN d.user_id END)
             / COUNT(DISTINCT f.user_id) * 100, 2) AS d1_pct,
       ROUND(COUNT(DISTINCT CASE WHEN d.order_date = date_add(f.first_dt, 3) THEN d.user_id END)
             / COUNT(DISTINCT f.user_id) * 100, 2) AS d3_pct,
       ROUND(COUNT(DISTINCT CASE WHEN d.order_date = date_add(f.first_dt, 7) THEN d.user_id END)
             / COUNT(DISTINCT f.user_id) * 100, 2) AS d7_pct
FROM f LEFT JOIN dwd_order_detail d ON d.user_id = f.user_id
GROUP BY f.first_dt
ORDER BY dt
LIMIT 6;
