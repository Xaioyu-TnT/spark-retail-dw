-- 题1 按周汇总 GMV 与订单数（周一开始）
SELECT date_trunc('week', order_date)                     AS week_start,
       COUNT(DISTINCT order_id)                           AS orders,
       COUNT(DISTINCT user_id)                            AS uv,
       ROUND(SUM(amount), 2)                              AS gmv
FROM dwd_order_detail
GROUP BY date_trunc('week', order_date)
ORDER BY week_start
LIMIT 6;
