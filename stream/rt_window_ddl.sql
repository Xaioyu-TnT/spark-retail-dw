-- 事件时间窗口结果表（dws_daily_gmv_window.sql 的 MySQL sink）
CREATE DATABASE IF NOT EXISTS rt_dw DEFAULT CHARACTER SET utf8mb4;

USE rt_dw;

CREATE TABLE IF NOT EXISTS dws_daily_gmv_window (
  dt DATE NOT NULL,
  window_start VARCHAR(40) DEFAULT NULL,
  window_end VARCHAR(40) DEFAULT NULL,
  gmv DOUBLE DEFAULT NULL,
  PRIMARY KEY (dt)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;
