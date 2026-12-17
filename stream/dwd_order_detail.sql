-- DWD 层：读取 ODS 的两个 CDC topic，join 订单 + 明细，只保留 paid
-- 两路 sink：Kafka dwd_order_detail（upsert-kafka）+ MySQL rt_dw.dwd_order_detail（JDBC upsert）
SET 'execution.checkpointing.interval' = '5s';
SET 'execution.checkpointing.storage' = 'filesystem';
SET 'execution.checkpointing.dir' = 'file:///home/data/flink-checkpoints';
SET 'execution.runtime-mode' = 'streaming';

CREATE TABLE orders_src (
  order_id INT,
  user_id INT,
  order_date DATE,
  order_status STRING,
  PRIMARY KEY (order_id) NOT ENFORCED
) WITH (
  'connector' = 'kafka',
  'topic' = 'ods_orders_cdc',
  'properties.bootstrap.servers' = 'localhost:9092',
  'properties.group.id' = 'dwd_orders',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'debezium-json'
);

CREATE TABLE items_src (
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
  'properties.group.id' = 'dwd_items',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'debezium-json'
);

CREATE TABLE dwd_sink (
  order_id INT,
  item_id INT,
  user_id INT,
  product_id INT,
  order_date STRING,
  quantity INT,
  unit_price DOUBLE,
  amount DOUBLE,
  PRIMARY KEY (order_id, item_id) NOT ENFORCED
) WITH (
  'connector' = 'upsert-kafka',
  'topic' = 'dwd_order_detail',
  'properties.bootstrap.servers' = 'localhost:9092',
  'key.format' = 'json',
  'value.format' = 'json'
);

CREATE TABLE dwd_mysql_sink (
  order_id INT,
  item_id INT,
  user_id INT,
  product_id INT,
  order_date DATE,
  quantity INT,
  unit_price DOUBLE,
  amount DOUBLE,
  PRIMARY KEY (order_id, item_id) NOT ENFORCED
) WITH (
  'connector' = 'jdbc',
  'url' = 'jdbc:mysql://localhost:3306/rt_dw?useSSL=false&serverTimezone=UTC&characterEncoding=UTF-8',
  'table-name' = 'dwd_order_detail',
  'username' = 'cdc',
  'password' = '123456',
  'driver' = 'com.mysql.cj.jdbc.Driver'
);

CREATE TEMPORARY VIEW dwd_detail AS
SELECT o.order_id,
       i.item_id,
       o.user_id,
       i.product_id,
       o.order_date,
       i.quantity,
       i.unit_price,
       i.quantity * i.unit_price AS amount
FROM orders_src o
JOIN items_src i ON o.order_id = i.order_id
WHERE o.order_status = 'paid';

BEGIN STATEMENT SET;
INSERT INTO dwd_sink
SELECT order_id, item_id, user_id, product_id,
       CAST(order_date AS STRING), quantity, unit_price, amount
FROM dwd_detail;
INSERT INTO dwd_mysql_sink
SELECT order_id, item_id, user_id, product_id,
       order_date, quantity, unit_price, amount
FROM dwd_detail;
END;
