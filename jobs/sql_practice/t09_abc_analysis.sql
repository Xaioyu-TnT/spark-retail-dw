-- 题9 ABC 分析：商品按 GMV 降序累计，找出贡献 80% GMV 的商品占比
WITH p AS (
    SELECT product_id, SUM(amount) AS gmv FROM dwd_order_detail GROUP BY product_id
),
r AS (
    SELECT product_id, gmv,
           ROW_NUMBER() OVER (ORDER BY gmv DESC)                        AS rn,
           SUM(gmv) OVER (ORDER BY gmv DESC
                          ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS cum_gmv,
           SUM(gmv) OVER ()                                          AS total_gmv,
           COUNT(*) OVER ()                                          AS total_products
    FROM p
)
SELECT COUNT(*)                                                       AS products_for_80pct,
       MAX(total_products)                                            AS total_products,
       ROUND(COUNT(*) / MAX(total_products) * 100, 2)                 AS product_pct,
       ROUND(MAX(cum_gmv) / MAX(total_gmv) * 100, 2)                  AS gmv_pct
FROM r
WHERE cum_gmv <= total_gmv * 0.8;
