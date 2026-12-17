-- 源库侧复核（在 MySQL 8.0 的 demo_db 里执行）
-- 预期：orders = 100,000；items = 200,008；paid_gmv = 931,323,579.76
USE demo_db;

SELECT 'orders' AS table_name, COUNT(*) AS rows_cnt FROM ods_orders
UNION ALL
SELECT 'items', COUNT(*) FROM ods_order_items;

SELECT ROUND(SUM(i.quantity * i.unit_price), 2) AS paid_gmv
FROM ods_orders o
JOIN ods_order_items i ON o.order_id = i.order_id
WHERE o.order_status = 'paid';

-- 90 天按日 GMV 明细（用于和 Flink print 输出逐日/合计对比）
SELECT o.order_date, ROUND(SUM(i.quantity * i.unit_price), 2) AS gmv
FROM ods_orders o
JOIN ods_order_items i ON o.order_id = i.order_id
WHERE o.order_status = 'paid'
GROUP BY o.order_date
ORDER BY o.order_date;
