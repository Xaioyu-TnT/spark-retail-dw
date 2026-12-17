-- MySQL ods_order_items -> Kafka ods_order_items_cdc（Flink CDC，debezium-json）
SET 'execution.checkpointing.interval' = '5s';
SET 'execution.runtime-mode' = 'streaming';

CREATE TABLE order_items (
  item_id INT,
  order_id INT,
  product_id INT,
  quantity INT,
  unit_price DOUBLE,
  PRIMARY KEY (item_id) NOT ENFORCED
) WITH (
  'connector' = 'mysql-cdc',
  'hostname' = 'localhost',
  'port' = '3306',
  'username' = 'cdc',
  'password' = '123456',
  'database-name' = 'demo_db',
  'table-name' = 'ods_order_items',
  'server-time-zone' = 'UTC'
);

CREATE TABLE kafka_items_sink (
  item_id INT,
  order_id INT,
  product_id INT,
  quantity INT,
  unit_price DOUBLE,
  PRIMARY KEY (item_id) NOT ENFORCED
) WITH (
  'connector' = 'kafka',
  'topic' = 'ods_order_items_cdc',
  'properties.bootstrap.servers' = 'localhost:9092',
  'format' = 'debezium-json'
);

INSERT INTO kafka_items_sink SELECT * FROM order_items;
