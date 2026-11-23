-- 题3 订单金额的中位数（percentile_approx，面试常问）
SELECT ROUND(percentile_approx(amount, 0.5), 2) AS median_amount,
       ROUND(AVG(amount), 2)                    AS avg_amount,
       ROUND(MIN(amount), 2)                    AS min_amount,
       ROUND(MAX(amount), 2)                    AS max_amount
FROM dwd_order_detail;
