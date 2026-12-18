-- 连通性冒烟测试：只读 ods_orders 并 print，不经过 Kafka
-- 用于排查 MySQL CDC 连接/认证/时区问题
SET 'execution.checkpointing.interval' = '3s';
SET 'execution.runtime-mode' = 'streaming';

CREATE TABLE orders (
  order_id INT,
  user_id INT,
  order_date DATE,
  event_time TIMESTAMP(3),
  order_status STRING,
  PRIMARY KEY (order_id) NOT ENFORCED
) WITH (
  'connector' = 'mysql-cdc',
  'hostname' = 'localhost',
  'port' = '3306',
  'username' = 'cdc',
  'password' = '123456',
  'database-name' = 'demo_db',
  'table-name' = 'ods_orders',
  'server-time-zone' = 'UTC'
);

CREATE TABLE print_sink (
  order_id INT,
  user_id INT,
  order_date DATE,
  event_time TIMESTAMP(3),
  order_status STRING
) WITH ('connector' = 'print');

INSERT INTO print_sink SELECT * FROM orders;
