-- 实时层 MySQL 落地复核（在 MySQL 里执行）
-- 预期：DWD 120,322 行 / SUM(amount) 931,323,579.76；ADS 90 行 / SUM(gmv) 931,323,579.76
SELECT 'rt_dwd' AS object, COUNT(*) AS rows_cnt, ROUND(SUM(amount), 2) AS total
FROM rt_dw.dwd_order_detail;

SELECT 'rt_ads' AS object, COUNT(*) AS rows_cnt, ROUND(SUM(gmv), 2) AS total
FROM rt_dw.ads_daily_gmv;

-- DWD 按日汇总 vs ADS 逐日对比：应为 0 行差异
SELECT COUNT(*) AS daily_mismatch
FROM (
  SELECT order_date AS dt, ROUND(SUM(amount), 2) AS gmv
  FROM rt_dw.dwd_order_detail
  GROUP BY order_date
) d
JOIN rt_dw.ads_daily_gmv a ON d.dt = a.dt
WHERE ABS(d.gmv - a.gmv) > 0.01;

-- ADS 中是否存在 DWD 没有的日期：应为 0
SELECT COUNT(*) AS extra_ads_dates
FROM rt_dw.ads_daily_gmv a
LEFT JOIN (
  SELECT order_date AS dt, ROUND(SUM(amount), 2) AS gmv
  FROM rt_dw.dwd_order_detail
  GROUP BY order_date
) d ON a.dt = d.dt
WHERE d.dt IS NULL;
