-- 题12 按「首单品类」分组，看后续复购率差异
WITH f AS (
    SELECT user_id, MIN(order_date) AS first_dt FROM dwd_order_detail GROUP BY user_id
),
first_cat AS (
    SELECT user_id, category
    FROM (
        SELECT d.user_id, d.category,
               ROW_NUMBER() OVER (PARTITION BY d.user_id ORDER BY d.amount DESC) AS rn
        FROM dwd_order_detail d JOIN f ON d.user_id = f.user_id AND d.order_date = f.first_dt
    ) x
    WHERE rn = 1
),
u AS (
    SELECT user_id, COUNT(DISTINCT order_id) AS cnt FROM dwd_order_detail GROUP BY user_id
)
SELECT fc.category                              AS first_category,
       COUNT(*)                                 AS users,
       SUM(CASE WHEN u.cnt >= 2 THEN 1 ELSE 0 END)                AS repeat_users,
       ROUND(SUM(CASE WHEN u.cnt >= 2 THEN 1 ELSE 0 END) / COUNT(*) * 100, 2) AS repeat_pct
FROM first_cat fc JOIN u ON fc.user_id = u.user_id
GROUP BY fc.category
ORDER BY repeat_pct DESC;
