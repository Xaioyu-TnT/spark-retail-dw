-- 实时链路源库 demo_db 的两张表（与 VM 上实际 MySQL 8.0 表一致）
-- 数据来自 jobs/gen_data.py 的订单/明细；导入后行数应为 100,000 / 200,008
CREATE DATABASE IF NOT EXISTS demo_db DEFAULT CHARACTER SET utf8mb4;

USE demo_db;

CREATE TABLE IF NOT EXISTS ods_orders (
  order_id INT NOT NULL,
  user_id INT DEFAULT NULL,
  order_date DATE DEFAULT NULL,
  event_time DATETIME(3) NOT NULL,
  order_status TEXT,
  PRIMARY KEY (order_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

CREATE TABLE IF NOT EXISTS ods_order_items (
  item_id INT NOT NULL,
  order_id INT DEFAULT NULL,
  product_id INT DEFAULT NULL,
  quantity INT DEFAULT NULL,
  unit_price DOUBLE DEFAULT NULL,
  PRIMARY KEY (item_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;
