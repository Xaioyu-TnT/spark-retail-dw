-- MySQL ods_orders -> Kafka ods_orders_cdc（Flink CDC，debezium-json）
SET 'execution.checkpointing.interval' = '5s';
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

CREATE TABLE kafka_sink (
  order_id INT,
  user_id INT,
  order_date DATE,
  event_time TIMESTAMP(3),
  order_status STRING,
  PRIMARY KEY (order_id) NOT ENFORCED
) WITH (
  'connector' = 'kafka',
  'topic' = 'ods_orders_cdc',
  'properties.bootstrap.servers' = 'localhost:9092',
  'format' = 'debezium-json'
);

INSERT INTO kafka_sink SELECT * FROM orders;
