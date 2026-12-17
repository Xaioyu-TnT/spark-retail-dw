-- 事件时间窗口结果复核（MySQL）
SELECT 'window_days' AS item, COUNT(*) AS value
FROM rt_dw.dws_daily_gmv_window;

SELECT 'window_gmv_sum' AS item, ROUND(SUM(gmv), 2) AS value
FROM rt_dw.dws_daily_gmv_window;

-- 事件时间窗口结果 vs 现有 DWS（按日连续聚合）逐日差异：应为 0
SELECT COUNT(*) AS mismatch_days
FROM rt_dw.dws_daily_gmv_window w
JOIN rt_dw.ads_daily_gmv a ON w.dt = a.dt
WHERE ABS(w.gmv - a.gmv) > 0.01;

SELECT w.dt, w.window_start, w.window_end, w.gmv
FROM rt_dw.dws_daily_gmv_window w
ORDER BY w.dt
LIMIT 3;
