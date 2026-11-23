-- 题4 订单金额的 P90 分位数（大额订单的门槛）
SELECT ROUND(percentile_approx(amount, 0.9), 2) AS p90_amount,
       ROUND(percentile_approx(amount, 0.99), 2) AS p99_amount
FROM dwd_order_detail;
