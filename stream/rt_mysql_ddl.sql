-- 实时层落 MySQL：DWD 明细 + ADS 日 GMV（数据库 rt_dw）
-- 先建表，再运行 dwd_order_detail.sql / dws_ads_daily_gmv.sql；JDBC sink 会按主键 upsert
-- DWD 字段与离线 warehouse_v2.dwd_order_detail 对齐（另加 event_time 事件时间）
CREATE DATABASE IF NOT EXISTS rt_dw DEFAULT CHARACTER SET utf8mb4;

USE rt_dw;

CREATE TABLE IF NOT EXISTS dwd_order_detail (
  order_id INT NOT NULL,
  item_id INT NOT NULL,
  user_id INT DEFAULT NULL,
  product_id INT DEFAULT NULL,
  category VARCHAR(16) DEFAULT NULL,
  region_name VARCHAR(16) DEFAULT NULL,
  order_status VARCHAR(16) DEFAULT NULL,
  quantity INT DEFAULT NULL,
  unit_price DOUBLE DEFAULT NULL,
  amount DECIMAL(12, 2) DEFAULT NULL,
  age_group VARCHAR(8) DEFAULT NULL,
  order_date DATE DEFAULT NULL,
  event_time DATETIME(3) DEFAULT NULL,
  PRIMARY KEY (order_id, item_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

CREATE TABLE IF NOT EXISTS ads_daily_gmv (
  dt DATE NOT NULL,
  gmv DOUBLE DEFAULT NULL,
  PRIMARY KEY (dt)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;
