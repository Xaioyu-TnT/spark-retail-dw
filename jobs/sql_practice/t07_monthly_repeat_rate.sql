-- 题7 月度复购率（当月下单 >=2 次的用户占比）
WITH u AS (
    SELECT date_format(order_date, 'yyyy-MM') AS ym,
           user_id,
           COUNT(DISTINCT order_id)           AS cnt
    FROM dwd_order_detail
    GROUP BY date_format(order_date, 'yyyy-MM'), user_id
)
SELECT ym,
       COUNT(*)                                                        AS active_users,
       SUM(CASE WHEN cnt >= 2 THEN 1 ELSE 0 END)                       AS repeat_users,
       ROUND(SUM(CASE WHEN cnt >= 2 THEN 1 ELSE 0 END) / COUNT(*) * 100, 2) AS repeat_pct
FROM u
GROUP BY ym
ORDER BY ym;
