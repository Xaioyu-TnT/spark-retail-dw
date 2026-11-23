-- 题5 订单金额分段统计（CASE WHEN 分桶 + 占比）
WITH b AS (
    SELECT order_id, amount,
           CASE WHEN amount < 1000                  THEN '1k以下'
                WHEN amount < 5000                  THEN '1k-5k'
                WHEN amount < 10000                 THEN '5k-10k'
                ELSE '1w以上' END                    AS bucket
    FROM dwd_order_detail
)
SELECT bucket,
       COUNT(DISTINCT order_id)                                                  AS orders,
       ROUND(COUNT(DISTINCT order_id) / SUM(COUNT(DISTINCT order_id)) OVER () * 100, 2) AS order_pct,
       ROUND(SUM(amount), 2)                                                     AS gmv
FROM b
GROUP BY bucket
ORDER BY gmv DESC;
